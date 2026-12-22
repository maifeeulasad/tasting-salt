#![no_main]

use libfuzzer_sys::fuzz_target;
use salt_expr::{EvalScope, RhaiEngine, ScriptEngine};

fuzz_target!(|data: &[u8]| {
    if let Ok(src) = std::str::from_utf8(data) {
        let engine = RhaiEngine::new();
        let _ = engine.compile_check(src);
        let scope = EvalScope::default();
        let _ = engine.interpolate(src, &scope);
    }
});
