use std::collections::HashMap;
use std::thread;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use wasmtime::component::{Component, HasSelf, Linker};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder};

use crate::Failure;

wasmtime::component::bindgen!({
    path: "../../wit/fleet-extension.wit",
    world: "extension",
    additional_derives: [serde::Serialize],
});

const MAX_STORES: usize = 4;
const MAX_MEMORY: usize = 64 * 1024 * 1024;
const FUEL: u64 = 10_000_000;
const TICK_MS: u64 = 10;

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
    invalidated: bool,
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
    store.set_epoch_deadline(2_000 / TICK_MS);
    store.set_fuel(FUEL)
}

impl Guest {
    fn new(pre: &ExtensionPre<State>) -> wasmtime::Result<Self> {
        let limits = StoreLimitsBuilder::new()
            .memories(1)
            .memory_size(MAX_MEMORY)
            .tables(4)
            .table_elements(10_000)
            .instances(16)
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
        store.set_hostcall_fuel(256 * 1024);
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
        let mut config = Config::new();
        config
            .consume_fuel(true)
            .epoch_interruption(true)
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

    pub(crate) fn invoke(
        &mut self,
        scope: Scope,
        operation: Operation,
    ) -> Result<Response, Failure> {
        let guest = self.guests.get_mut(&scope).ok_or(Failure::Scope)?;
        guest.invoke(operation).map_err(|_| {
            self.guests.remove(&scope);
            Failure::Trap
        })
    }

    pub(crate) fn close(&mut self, scope: Scope) -> Result<(), Failure> {
        self.guests.remove(&scope).map(|_| ()).ok_or(Failure::Scope)
    }
}

#[cfg(test)]
mod tests {
    use super::{Guest, Runtime};

    fn guest() -> Guest {
        let runtime = Runtime::compile(include_bytes!("../fixtures/guest.wasm"))
            .ok()
            .unwrap();
        Guest::new(&runtime.pre).unwrap()
    }

    #[test]
    fn epoch_interrupts_with_fuel_remaining() {
        let mut guest = guest();
        guest
            .bindings
            .call_on_event(&mut guest.store, "main", 1)
            .unwrap();
        for _ in 0..200 {
            guest.store.engine().increment_epoch();
        }
        let error = guest
            .bindings
            .call_on_event(&mut guest.store, "main", 1)
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<wasmtime::Trap>(),
            Some(&wasmtime::Trap::Interrupt)
        );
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
