use crate::Locks;
use nest_core::{
    injector::instance_wrapper::InjectionToken,
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata, NativeProvider},
};
use std::sync::Arc;

#[derive(Default)]
pub struct LocksModule;

impl LocksModule {
    pub fn for_root(locks: Locks) -> ModuleDefinition {
        let mut module = ModuleMetadata::new::<Self>("LocksModule");
        let token = InjectionToken::of::<Locks>();
        module.providers.push(NativeProvider::value(
            token.clone(),
            "Locks",
            Arc::new(locks),
        ));
        module.exports.push(token);
        ModuleDefinition::dynamic_module(module)
    }
}
