use super::*;

#[test]
fn old_workflow_pin_keeps_delegation_and_planning_without_adding_diagnose() {
    let mut step = Authority {
        subject: Subject::Agent {
            catalog: None,
            digest: "agent".into(),
        },
        profile: "profile".into(),
        revision: 1,
        permissions: Permissions::default(),
        credential: None,
        credential_id: None,
        model: "fixture".into(),
        choice: Choice::Profile,
        tiers: std::collections::BTreeMap::new(),
        destinations: std::collections::BTreeSet::new(),
    };
    step.permissions
        .rights
        .extend([Right::Delegate, Right::Split, Right::AmendOwnPlan]);
    let mut workflow = step.clone();
    workflow.permissions.rights = [Right::WorkflowAgent {
        node: "review".into(),
        digest: step.digest().unwrap(),
    }]
    .into();
    let mut candidate = step.clone();
    candidate.permissions.rights.insert(Right::Diagnose);
    assert!(match_pin(&workflow, "review", &mut candidate).unwrap());
    assert_eq!(candidate, step);
    candidate.permissions.rights.insert(Right::Workspace);
    assert!(!match_pin(&workflow, "review", &mut candidate).unwrap());
}
