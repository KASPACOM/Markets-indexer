//! Scheduling preferences only. Hard preparation and recovery budgets live elsewhere.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct WindowWorkTarget {
    pub inputs: usize,
    pub body_bytes: usize,
}

impl Default for WindowWorkTarget {
    fn default() -> Self {
        Self { inputs: 1024, body_bytes: 512 * 1024 }
    }
}

impl WindowWorkTarget {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|name| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(format!("{name} must be Unicode")),
        })
    }

    pub fn from_lookup(mut lookup: impl FnMut(&str) -> Result<Option<String>, String>) -> Result<Self, String> {
        fn parse(value: Option<String>, name: &str, default: usize, maximum: usize) -> Result<usize, String> {
            let Some(value) = value else { return Ok(default) };
            let parsed = value.parse::<usize>().ok().filter(|n| (1..=maximum).contains(n));
            parsed.ok_or_else(|| format!("{name} must be an integer in 1..={maximum}"))
        }
        let defaults = Self::default();
        Ok(Self {
            inputs: parse(lookup("SHADOW_WINDOW_INPUT_TARGET")?, "SHADOW_WINDOW_INPUT_TARGET", defaults.inputs, 65536)?,
            body_bytes: parse(lookup("SHADOW_WINDOW_BODY_BYTES_TARGET")?, "SHADOW_WINDOW_BODY_BYTES_TARGET", defaults.body_bytes, 32 * 1024 * 1024)?,
        })
    }

    pub fn allows(self, blocks: usize, inputs: usize, body_bytes: usize) -> bool {
        blocks <= 1 || (inputs <= self.inputs && body_bytes <= self.body_bytes)
    }
}

#[cfg(test)]
#[path = "shadow_work_target_tests.rs"]
mod tests;
