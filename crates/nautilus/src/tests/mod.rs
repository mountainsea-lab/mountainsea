#[path = "config_mapping.rs"]
mod config_mapping;

#[test]
fn profile_selection_does_not_change_the_platform_profile() {
    let selection = crate::RuntimeSelection {
        profile: mountainsea_core::TradingProfile::Paper,
    };
    assert_eq!(selection.profile(), mountainsea_core::TradingProfile::Paper);
}
