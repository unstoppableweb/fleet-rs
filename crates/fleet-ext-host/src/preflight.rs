use fleet_protocol::extension::{MAX_COMPONENT_DEPTH, MAX_COMPONENT_INSTANCES, MAX_CORE_INSTANCES};
use wasmtime::wasmparser::{
    ComponentAlias as Alias, ComponentExternalKind::Component, ComponentInstance,
    ComponentOuterAliasKind, Instance, Parser, Payload,
};

use crate::Failure;

#[derive(Clone, Copy, Default)]
struct Counts {
    components: usize,
    cores: usize,
}

#[derive(Default)]
struct Level {
    // Definitions, component exports and outer aliases each consume at least 4 distinct bytes.
    // A 16 MiB upload adds at most 4,194,304 entries across all levels (64 MiB of data on 64-bit).
    definitions: Vec<Counts>,
    total: Counts,
}

impl Level {
    fn definition(&self, index: u32) -> Result<Counts, Failure> {
        self.definitions
            .get(index as usize)
            .copied()
            .ok_or(Failure::Compile)
    }

    fn add(&mut self, components: usize, cores: usize) {
        // Each instantiation adds two cached counts once. Sums stop at usize::MAX.
        self.total.components = self.total.components.saturating_add(components);
        self.total.cores = self.total.cores.saturating_add(cores);
    }

    fn check_limits(&self) -> Result<(), Failure> {
        if self.total.components > MAX_COMPONENT_INSTANCES || self.total.cores > MAX_CORE_INSTANCES
        {
            return Err(Failure::Capacity);
        }
        Ok(())
    }
}

// Preflight counts declared instantiations. The store also counts engine-generated adapters at open.
pub(crate) fn check(bytes: &[u8]) -> Result<(), Failure> {
    let mut current = Level::default();
    let mut parents = Vec::new();
    let mut in_module = false;
    let malformed = |_| Failure::Compile;
    // One pass over the upload. wasmparser holds at most 100,000 arguments or exports per instance.
    for payload in Parser::new(0).parse_all(bytes) {
        match payload.map_err(malformed)? {
            Payload::UnknownSection { .. } => return Err(Failure::Compile),
            Payload::ModuleSection { .. } => in_module = true,
            Payload::End(_) if in_module => in_module = false,
            Payload::ComponentSection { .. } => {
                // We save 64 parents. parse_all can save one more for a module or a rejected child.
                if parents.len() >= MAX_COMPONENT_DEPTH {
                    return Err(Failure::Capacity);
                }
                parents.push(std::mem::take(&mut current));
            }
            Payload::End(_) => {
                let Some(mut parent) = parents.pop() else {
                    return current.check_limits();
                };
                parent.definitions.push(current.total);
                current = parent;
            }
            Payload::InstanceSection(section) => {
                for item in section {
                    if matches!(item.map_err(malformed)?, Instance::Instantiate { .. }) {
                        current.add(0, 1);
                    }
                }
            }
            Payload::ComponentInstanceSection(section) => {
                for item in section {
                    if let ComponentInstance::Instantiate {
                        component_index, ..
                    } = item.map_err(malformed)?
                    {
                        let nested = current.definition(component_index)?;
                        current.add(nested.components.saturating_add(1), nested.cores);
                    }
                }
            }
            Payload::ComponentAliasSection(section) => {
                for alias in section {
                    match alias.map_err(malformed)? {
                        Alias::Outer {
                            kind: ComponentOuterAliasKind::Component,
                            count,
                            index,
                        } => {
                            // At most 65 scopes per alias, including the current level.
                            let mut scopes = std::iter::once(&current).chain(parents.iter().rev());
                            let outer = scopes.nth(count as usize).ok_or(Failure::Compile)?;
                            let counts = outer.definition(index)?;
                            current.definitions.push(counts);
                        }
                        // Reject component imports and instance-export aliases even if supplied locally.
                        Alias::InstanceExport {
                            kind: Component, ..
                        } => return Err(Failure::Import),
                        _ => {}
                    }
                }
            }
            Payload::ComponentImportSection(section) => {
                for item in section {
                    if item.map_err(malformed)?.ty.kind() == Component {
                        return Err(Failure::Import);
                    }
                }
            }
            Payload::ComponentExportSection(section) => {
                for item in section {
                    let export = item.map_err(malformed)?;
                    if export.kind == Component {
                        let counts = current.definition(export.index)?;
                        current.definitions.push(counts);
                    }
                }
            }
            _ => {}
        }
    }
    Err(Failure::Compile)
}
