use std::collections::HashMap;
use std::thread;
use std::time::Duration;

use fleet_protocol::extension::{
    DEADLINE_MS, FUEL, MAX_CORE_INSTANCES, MAX_LIFT, MAX_MEMORIES, MAX_MEMORY, MAX_STORES,
    MAX_TABLE_ELEMENTS, MAX_TABLES, TICK_MS,
};
use serde::{Deserialize, Serialize};
use wasmtime::component::{Component, HasSelf, Linker};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder};

use crate::{Failure, Reply, preflight};

wasmtime::component::bindgen!({
    path: "../../wit/fleet-extension.wit",
    world: "extension",
    additional_derives: [serde::Serialize],
});

#[derive(Clone, Copy, Deserialize, Eq, Hash, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Scope {
    session: u64,
    activation: u64,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum Operation {
    CallTool {
        name: String,
        arguments_json: String,
    },
    Render {
        tab: String,
    },
    OnEvent {
        tab: String,
        handle: u32,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Output {
    Tool(Result<String, String>),
    Panel(Vec<PanelNode>),
    Event,
}

#[derive(Serialize)]
pub(crate) struct Response {
    output: Output,
    pub(crate) invalidated: bool,
}

struct State {
    limits: StoreLimits,
    invalidated: bool,
}

impl ExtensionImports for State {
    fn invalidate(&mut self) {
        self.invalidated = true;
    }
}

struct Guest {
    store: Store<State>,
    bindings: Extension,
}

fn budget(store: &mut Store<State>) -> wasmtime::Result<()> {
    store.set_epoch_deadline(DEADLINE_MS / TICK_MS);
    store.set_fuel(FUEL)
}

impl Guest {
    fn new(pre: &ExtensionPre<State>) -> wasmtime::Result<Self> {
        let limits = StoreLimitsBuilder::new()
            .memories(MAX_MEMORIES)
            .memory_size(MAX_MEMORY)
            .tables(MAX_TABLES)
            .table_elements(MAX_TABLE_ELEMENTS)
            .instances(MAX_CORE_INSTANCES)
            .trap_on_grow_failure(true)
            .build();
        let mut store = Store::new(
            pre.engine(),
            State {
                limits,
                invalidated: false,
            },
        );
        store.limiter(|state| &mut state.limits);
        store.set_hostcall_fuel(MAX_LIFT);
        budget(&mut store)?;
        let bindings = pre.instantiate(&mut store)?;
        Ok(Self { store, bindings })
    }

    fn invoke(&mut self, operation: Operation) -> wasmtime::Result<Response> {
        let store = &mut self.store;
        budget(store)?;
        let output = match operation {
            Operation::CallTool {
                name,
                arguments_json,
            } => Output::Tool(
                self.bindings
                    .call_call_tool(&mut *store, &name, &arguments_json)?,
            ),
            Operation::Render { tab } => {
                Output::Panel(self.bindings.call_render(&mut *store, &tab)?)
            }
            Operation::OnEvent { tab, handle } => {
                self.bindings.call_on_event(&mut *store, &tab, handle)?;
                Output::Event
            }
        };
        Ok(Response {
            output,
            invalidated: std::mem::take(&mut store.data_mut().invalidated),
        })
    }
}

pub(crate) struct Runtime {
    pre: ExtensionPre<State>,
    guests: HashMap<Scope, Guest>,
}

impl Runtime {
    pub(crate) fn compile(bytes: &[u8]) -> Result<Self, Failure> {
        preflight::check(bytes)?;
        #[cfg(test)]
        tests::COMPILES.set(tests::COMPILES.get() + 1);
        let mut config = Config::new();
        config
            .consume_fuel(true)
            .epoch_interruption(true)
            // These images grow with the declared sizes, not with the upload.
            .memory_init_cow(false)
            .table_lazy_init(false)
            .memory_reservation(MAX_MEMORY as u64);
        let engine = Engine::new(&config).map_err(|_| Failure::Engine)?;
        let component = Component::from_binary(&engine, bytes).map_err(|_| Failure::Compile)?;
        let mut linker = Linker::new(&engine);
        Extension::add_to_linker::<_, HasSelf<State>>(&mut linker, |state| state)
            .map_err(|_| Failure::Engine)?;
        let instance = linker
            .instantiate_pre(&component)
            .map_err(|_| Failure::Import)?;
        let pre = ExtensionPre::new(instance).map_err(|_| Failure::Contract)?;
        let weak = engine.weak();
        thread::Builder::new()
            .spawn(move || {
                loop {
                    thread::sleep(Duration::from_millis(TICK_MS));
                    let Some(engine) = weak.upgrade() else { break };
                    engine.increment_epoch();
                }
            })
            .map_err(|_| Failure::Engine)?;
        Ok(Self {
            pre,
            guests: HashMap::new(),
        })
    }

    pub(crate) fn open(&mut self, scope: Scope) -> Result<(), Failure> {
        if self.guests.contains_key(&scope) {
            return Err(Failure::Scope);
        }
        if self.guests.len() == MAX_STORES {
            return Err(Failure::Capacity);
        }
        let guest = Guest::new(&self.pre).map_err(|_| Failure::Instantiate)?;
        self.guests.insert(scope, guest);
        Ok(())
    }

    pub(crate) fn invoke(&mut self, scope: Scope, operation: Operation) -> Result<Reply, Failure> {
        let guest = self.guests.get_mut(&scope).ok_or(Failure::Scope)?;
        match guest.invoke(operation) {
            Ok(response) => Ok(Reply::Result(response)),
            Err(error) => {
                let invalidated = guest.store.data().invalidated;
                self.guests.remove(&scope);
                if error.downcast_ref::<wasmtime::Trap>()
                    == Some(&wasmtime::Trap::HostcallFuelExhausted)
                {
                    return Ok(Reply::oversized("trap", invalidated));
                }
                Err(Failure::Trap)
            }
        }
    }

    pub(crate) fn close(&mut self, scope: Scope) -> Result<(), Failure> {
        self.guests.remove(&scope).map(|_| ()).ok_or(Failure::Scope)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::{Guest, Runtime};

    thread_local! {
        pub(super) static COMPILES: Cell<usize> = const { Cell::new(0) };
    }

    #[test]
    fn a_refused_component_never_reaches_the_compiler() {
        let one = "(core instance (instantiate $empty))";
        for (count, compiles) in [(17, 0), (16, 1)] {
            let source = format!("(component (core module $empty) {})", one.repeat(count));
            // Neither component provides the extension world.
            assert!(Runtime::compile(&wat::parse_str(source).unwrap()).is_err());
            assert_eq!(COMPILES.get(), compiles, "{count} instances");
        }
    }

    #[test]
    fn the_epoch_ticker_interrupts_a_running_guest() {
        let mut guest = guest();
        guest.store.set_epoch_deadline(1);
        // Without a tick, the guest ends on this fuel instead.
        guest.store.set_fuel(10_000_000_000).unwrap();
        let error = guest
            .bindings
            .call_on_event(&mut guest.store, "main", 11)
            .unwrap_err();
        let trap = error.downcast_ref::<wasmtime::Trap>();
        assert_eq!(trap, Some(&wasmtime::Trap::Interrupt));
    }

    fn guest() -> Guest {
        let bytes = include_bytes!("../fixtures/guest.wasm");
        let runtime = Runtime::compile(bytes).ok().unwrap();
        Guest::new(&runtime.pre).unwrap()
    }

    #[test]
    fn epoch_interrupts_with_fuel_remaining() {
        let mut guest = guest();
        let invoke = |guest: &mut Guest| guest.bindings.call_on_event(&mut guest.store, "main", 1);
        invoke(&mut guest).unwrap();
        for _ in 0..200 {
            guest.store.engine().increment_epoch();
        }
        let error = invoke(&mut guest).unwrap_err();
        let trap = error.downcast_ref::<wasmtime::Trap>();
        assert_eq!(trap, Some(&wasmtime::Trap::Interrupt));
        assert!(guest.store.get_fuel().unwrap() > 0);
    }

    #[test]
    fn store_caps_core_instances_independently_of_preflight() {
        let mut guest = guest();
        let bytes = wat::parse_str("(module)").unwrap();
        let module = wasmtime::Module::from_binary(guest.store.engine(), &bytes).unwrap();
        for _ in 1..16 {
            wasmtime::Instance::new(&mut guest.store, &module, &[]).unwrap();
        }
        assert!(wasmtime::Instance::new(&mut guest.store, &module, &[]).is_err());
    }
}
