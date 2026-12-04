//! Provider-neutral session constraint enforcement and authentication checks (`specs` §13).

pub use dolgorae_spi::enforce_constraint;
use dolgorae_spi::{
    AuthMode, DriverError, DriverErrorKind, EffectiveAuthMode, EffectiveSettings,
    SessionConstraints, validate_session_constraints,
};

/// Rejects usage-billed authentication before session creation returns (`specs` §13.2).
pub fn enforce_required_auth(
    auth: &EffectiveAuthMode,
    code: Option<&str>,
) -> Result<(), DriverError> {
    if auth.value == AuthMode::UsageBilled {
        let msg = "usage-billed authentication is not permitted; subscription login required";
        return Err(DriverError::classified(
            DriverErrorKind::Auth,
            msg,
            Some(code.unwrap_or("usage_billed").into()),
        ));
    }
    Ok(())
}

/// Validates all requested [`SessionConstraints`] against [`EffectiveSettings`].
pub fn validate_constraints(
    c: &SessionConstraints,
    e: &mut EffectiveSettings,
) -> Result<(), DriverError> {
    validate_session_constraints(c, e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_spi::{Constraint, EffectiveSetting, ReadScope, SettingEvidence, WriteScope};

    #[test]
    fn enforce_required_auth_rejects_usage_billed_only() {
        assert!(
            enforce_required_auth(
                &EffectiveAuthMode::provider_reported(AuthMode::Subscription),
                None
            )
            .is_ok()
        );
        assert!(enforce_required_auth(&EffectiveAuthMode::unknown(), None).is_ok());
        assert!(
            enforce_required_auth(
                &EffectiveAuthMode::provider_reported(AuthMode::LoginRequired),
                None,
            )
            .is_ok()
        );
        let err = enforce_required_auth(
            &EffectiveAuthMode::provider_reported(AuthMode::UsageBilled),
            Some("apiKey"),
        )
        .expect_err("usage_billed must fail");
        assert_eq!(err.kind(), DriverErrorKind::Auth);
        assert_eq!(err.native_code(), Some("apiKey"));
    }

    #[test]
    fn validate_constraints_fails_required_and_preserves_observed_value_on_optional_mismatch() {
        let mut eff = EffectiveSettings {
            write_scope: EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly),
            network_access: EffectiveSetting::provider_reported(true),
            read_scope: EffectiveSetting::unverified_null(),
            ..EffectiveSettings::default()
        };
        let optional = SessionConstraints {
            write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
            read_scope: Some(Constraint::optional(ReadScope::WorkspaceOnly)),
            network_access: Some(Constraint::optional(false)),
            non_persistent_history: None,
        };
        validate_constraints(&optional, &mut eff).expect("optional mismatches proceed");
        assert_eq!(eff.write_scope.evidence, SettingEvidence::ProviderReported);
        assert_eq!(eff.read_scope, EffectiveSetting::unverified_null());
        assert_eq!(eff.network_access, EffectiveSetting::unverified(Some(true)));

        let req_fail = SessionConstraints {
            read_scope: Some(Constraint::required(ReadScope::WorkspaceOnly)),
            ..SessionConstraints::default()
        };
        let err = validate_constraints(&req_fail, &mut eff).expect_err("required unverified fails");
        assert!(matches!(err, DriverError::Unsupported(_)));
    }
}
