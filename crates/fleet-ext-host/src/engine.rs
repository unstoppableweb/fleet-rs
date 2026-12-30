use std::collections::HashMap;
use std::thread;
use std::time::Duration;

use fleet_protocol::extension::{
    DEADLINE_MS, FUEL, MAX_CORE_INSTANCES, MAX_LIFT, MAX_MEMORIES, MAX_MEMORY, MAX_STATE,
    MAX_STORES, MAX_TABLE_ELEMENTS, MAX_TABLES, STATE_CHUNK, TICK_MS,
};
use serde::{Deserialize, Serialize};
use wasmtime::component::{Component, HasSelf, Linker, TypedFunc};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder};

use crate::{Failure, Reply, preflight};

wasmtime::component::bindgen!({
    path: "../../wit/fleet-extension.wit",
    world: "extension",
    additional_derives: [serde::Serialize],
});

#[derive(Clone, Copy, Deserialize, Serialize, Eq, Hash, PartialEq)]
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
    #[serde(skip)]
    pub(crate) snapshot: Option<Scope>,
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
    saved: Option<Saved>,
}

type Restore = TypedFunc<(u32, Vec<u8>, bool), (bool,)>;
type Snapshot = TypedFunc<(u32,), ((Vec<u8>, bool),)>;

struct Saved {
    restore: Restore,
    snapshot: Snapshot,
    phase: Phase,
}

#[derive(PartialEq)]
enum Phase {
    Restore(u32),
    Ready,
    Snapshot(u32),
    Done,
}

fn next(offset: u32, len: usize, last: bool, malformed: Failure) -> Result<u32, Failure> {
    let end = offset as usize + len;
    if len > STATE_CHUNK || end > MAX_STATE || (!last && end == MAX_STATE) {
        return Err(Failure::StateSize);
    }
    if (!last && len != STATE_CHUNK) || (offset > 0 && len == 0) {
        return Err(malformed);
    }
    u32::try_from(end).map_err(|_| Failure::StateSize)
}

fn budget(store: &mut Store<State>) -> wasmtime::Result<()> {
    store.set_epoch_deadline(DEADLINE_MS / TICK_MS);
    store.set_fuel(FUEL)
}

impl Guest {
    fn new(pre: &ExtensionPre<State>, saved: bool) -> wasmtime::Result<Self> {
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
        let instance = pre.instance_pre().instantiate(&mut store)?;
        let bindings = Extension::new(&mut store, &instance)?;
        let saved = if saved {
            Some(Saved {
                restore: instance.get_typed_func(&mut store, "restore")?,
                snapshot: instance.get_typed_func(&mut store, "snapshot")?,
                phase: Phase::Restore(0),
            })
        } else {
            None
        };
        Ok(Self {
            store,
            bindings,
            saved,
        })
    }

    fn invoke(&mut self, operation: Operation) -> wasmtime::Result<Response> {
        let store = &mut self.store;
        if self.saved.is_none() {
            budget(store)?;
        }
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
            snapshot: None,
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

    pub(crate) fn open(&mut self, scope: Scope, saved: bool) -> Result<(), Failure> {
        if self.guests.contains_key(&scope) {
            return Err(Failure::Scope);
        }
        if self.guests.len() == MAX_STORES {
            return Err(Failure::Capacity);
        }
        let guest = Guest::new(&self.pre, saved).map_err(|_| Failure::Instantiate)?;
        self.guests.insert(scope, guest);
        Ok(())
    }

    pub(crate) fn restore(
        &mut self,
        scope: Scope,
        offset: u32,
        data: Vec<u8>,
        last: bool,
    ) -> Result<(), Failure> {
        let guest = self.guests.get_mut(&scope).ok_or(Failure::Scope)?;
        let saved = guest.saved.as_mut().ok_or(Failure::Contract)?;
        if saved.phase != Phase::Restore(offset) {
            return Err(Failure::Protocol);
        }
        saved.phase = Phase::Done;
        let end = next(offset, data.len(), last, Failure::Protocol)?;
        let Ok((accepted,)) = saved.restore.call(&mut guest.store, (offset, data, last)) else {
            self.guests.remove(&scope);
            return Err(Failure::Trap);
        };
        if !accepted {
            return Err(Failure::StateInvalid);
        }
        saved.phase = if last {
            Phase::Ready
        } else {
            Phase::Restore(end)
        };
        Ok(())
    }

    pub(crate) fn snapshot(&mut self, scope: Scope, offset: u32) -> Result<Reply, Failure> {
        let guest = self.guests.get_mut(&scope).ok_or(Failure::Scope)?;
        let saved = guest.saved.as_mut().ok_or(Failure::Contract)?;
        if saved.phase != Phase::Snapshot(offset) {
            return Err(Failure::Protocol);
        }
        saved.phase = Phase::Done;
        let Ok(((bytes, last),)) = saved.snapshot.call(&mut guest.store, (offset,)) else {
            self.guests.remove(&scope);
            return Err(Failure::Trap);
        };
        let end = next(offset, bytes.len(), last, Failure::StateInvalid)?;
        if !last {
            saved.phase = Phase::Snapshot(end);
        }
        Ok(Reply::State {
            scope,
            offset,
            data: data_encoding::BASE64.encode(&bytes),
            last,
        })
    }

    pub(crate) fn invoke(&mut self, scope: Scope, operation: Operation) -> Result<Reply, Failure> {
        let guest = self.guests.get_mut(&scope).ok_or(Failure::Scope)?;
        if let Some(saved) = &mut guest.saved {
            if !matches!(saved.phase, Phase::Restore(0) | Phase::Ready) {
                return Err(Failure::Protocol);
            }
            saved.phase = Phase::Done;
        }
        match guest.invoke(operation) {
            Ok(mut response) => {
                if guest.saved.is_some()
                    && matches!(&response.output, Output::Tool(Ok(_)) | Output::Event)
                {
                    response.snapshot = Some(scope);
                }
                Ok(Reply::Result(response))
            }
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

    pub(crate) fn allow_snapshot(&mut self, scope: Scope) {
        if let Some(guest) = self.guests.get_mut(&scope)
            && let Some(saved) = &mut guest.saved
        {
            saved.phase = Phase::Snapshot(0);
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
        Guest::new(&runtime.pre, false).unwrap()
    }

    #[test]
    fn saved_invocation_does_not_refill_spent_fuel() {
        let bytes = wat::parse_str(include_str!("../fixtures/state.wat")).unwrap();
        let runtime = Runtime::compile(&bytes).ok().unwrap();
        let mut guest = Guest::new(&runtime.pre, true).unwrap();
        guest.store.set_fuel(0).unwrap();
        let call = super::Operation::CallTool {
            name: "read".into(),
            arguments_json: "{}".into(),
        };
        let error = guest.invoke(call).err().unwrap();
        assert_eq!(
            error.downcast_ref::<wasmtime::Trap>(),
            Some(&wasmtime::Trap::OutOfFuel)
        );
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
