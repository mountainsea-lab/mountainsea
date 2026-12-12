//! Nautilus version boundary. Concrete builders are added after the pinned-revision spike.

use mountainsea_core::TradingProfile;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeSelection {
    pub profile: TradingProfile,
}

impl RuntimeSelection {
    #[must_use]
    pub const fn profile(self) -> TradingProfile {
        self.profile
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_selection_does_not_change_the_platform_profile() {
        let selection = RuntimeSelection {
            profile: TradingProfile::Paper,
        };
        assert_eq!(selection.profile(), TradingProfile::Paper);
    }
}
