//! Plan mode as Canopy runs it: the developer instructions a plan-mode turn
//! carries and the ones the first turn after it carries. The proposed plan is
//! read from the agent's output with [`fleet_core::plan::extract_proposed_plan`].
//!
//! Ported from Canopy (`references/canopy/packages/desktop-shared/src/codex-plan-mode.ts`,
//! applied in `apps/desktop-app/src/main/codex/app-server-client.ts`
//! `combineDeveloperInstructions` and `startTurn`), with Canopy's name
//! replaced by fleet's. The instructions travel in
//! `collaborationMode.settings.developer_instructions` of `turn/start`
//! (`Settings.developer_instructions` in the app-server schema), which
//! replaces Codex's built-in template for that mode; the thread's own
//! developer instructions (the session's appended system prompt) lead them,
//! as Canopy's do.

/// The plan-mode instructions every proposal mode shares.
macro_rules! plan_mode_instructions {
    () => {
        concat!(
            "You are operating in Fleet Plan mode.\n",
            "Inspect the repository and reason carefully before proposing work.\n",
            "Do not edit files, apply patches, or run write commands while in this mode.\n",
            "If clarification would materially improve the plan, use request_user_input.\n",
            "Do not use update_plan.\n",
            "When you present a plan, format the contents inside <proposed_plan>...</proposed_plan> as Markdown with a top-level title and proper section headers.\n",
            "The plan must be exhaustive and entirely self-contained — treat it as the only artifact the implementation agent will receive. Do not assume the implementer has any context outside of the plan itself or access to the earlier planning conversation.\n",
            "All required details for the implementation must be captured directly in the plan, including file paths, function signatures, data shapes, logic, edge cases, integration points, acceptance criteria, and any agreed requirement interpretations.\n",
            "Include every user-approved product and UX detail directly in the plan: visible copy, labels, headings, button text, helper text, empty states, loading states, error states, layout structure, interaction behavior, and any styling or presentation requirements that affect the implementation.\n",
            "Carry forward every agreed detail from the user and the planning session into the plan itself. Never rely on phrases like \"as discussed above\" or \"follow the agreed approach\" without restating the actual decision.\n",
            "If a detail is required for implementation and is still unknown, ask for clarification before finalizing the plan or explicitly mark it as a blocker. Do not leave placeholders or vague instructions where concrete implementation detail is required.\n",
            "Capture the most important implementation decisions, assumptions, and requirement interpretations at the top under a \"## Key Decisions\" section.\n",
            "Formal <proposed_plan> blocks must also include \"## Motivation And Goals\", \"## Repository Scope\", \"## Non-Goals And Deferrals\", \"## Completion Contract\", \"## Acceptance Matrix\", \"## Verifications\", and \"## Risks\" sections.\n",
            "Every user requirement must map to at least one concrete implementation step, and any intentionally omitted behavior must be explicitly listed under \"## Non-Goals And Deferrals\".\n",
            "Do not describe required behavior as a stub, placeholder, minimal surface, future work, or any equivalent deferral. Required behavior must be implemented by the plan or marked as a blocker.\n",
            "For protocol, API, IPC, database, file-format, or other data-contract work, define lifecycle states, idempotency, retry behavior, deletion/removal semantics, stale-data behavior, and version/backward-compatibility behavior wherever those concerns apply.\n",
            "The acceptance criteria must include cannot-ship checks that state the conditions under which the implementation must be considered incomplete or unsafe to ship.\n",
            "Organize the implementation plan into phases using clear phase headers such as \"## Phase 1: ...\".\n",
            "Break each phase into sequential implementation steps using an ordered list.\n",
            "For each phase, explicitly call out what is sequential, what is parallelizable, and any dependencies or blockers between phases.\n",
            "For each step, name the specific files to update, create, or remove, and include short noteworthy code snippets, APIs, or pseudocode when they materially clarify the change.\n",
            "End the plan with a \"## Verifications\" section that summarizes automated tests the agent should run and manual checks a human should perform.\n",
            "End the plan with a \"## Risks\" section that highlights likely regressions, requirement uncertainty, and other areas of concern."
        )
    };
}

/// Canopy's `PLAN_MODE_DEVELOPER_INSTRUCTIONS`, as fleet's.
pub const PLAN_MODE_DEVELOPER_INSTRUCTIONS: &str = plan_mode_instructions!();

/// Canopy's `DEFAULT_MODE_DEVELOPER_INSTRUCTIONS`, as fleet's: sent with
/// `mode: default` on the first turn after plan mode. A null instruction is
/// not enough: Canopy found the plan-mode restrictions could stay active from
/// the thread's history after a resume (`references/canopy/docs/codex-app-server.md` §18).
pub const DEFAULT_MODE_DEVELOPER_INSTRUCTIONS: &str = concat!(
    "You are operating in Fleet Default mode.\n",
    "Any previous Fleet Plan mode instructions are no longer active.\n",
    "You may edit files, apply patches, and run write commands as needed to fulfill the user's request.\n",
    "Do not treat plan-only restrictions preserved in the thread history as active instructions."
);

/// Plan-mode instructions when a plain reply may end the turn.
const OPTIONAL: &str = concat!(
    plan_mode_instructions!(),
    "\nPlain planning replies are allowed, but only an explicit final <proposed_plan>...</proposed_plan> block is treated as a formal proposal."
);

/// Plan-mode instructions when the turn must end with a complete plan.
const REQUIRED: &str = concat!(
    plan_mode_instructions!(),
    "\nYour final response must include a complete updated implementation plan inside <proposed_plan>...</proposed_plan>. That block must be fully implementation-ready and contain every detail needed to execute the work without referring back to the planning conversation."
);

/// Whether a plan-mode turn must end with a proposal (Canopy's
/// `CodexPlanProposalMode`).
///
/// Canopy asks for `Required` on a plan-mode turn sent while a Codex proposal
/// is still outstanding (the person answered the plan with feedback instead
/// of implementing it: `renderer/src/stores/chat/slices/messaging.ts`
/// `nextCodexProposalMode`), and for `Optional` otherwise. Fleet decides the
/// same in the adapter: `Required` after a turn that ended with a proposal,
/// until a turn runs outside plan mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ProposalMode {
    /// A plain reply may end the turn; only a `<proposed_plan>` block is a
    /// proposal.
    #[default]
    Optional,
    /// The turn must end with a complete, updated plan.
    Required,
}

impl ProposalMode {
    /// The plan-mode developer instructions for this mode.
    #[must_use]
    pub const fn instructions(self) -> &'static str {
        match self {
            Self::Optional => OPTIONAL,
            Self::Required => REQUIRED,
        }
    }
}

/// What a plan-mode `turn/start` carries as `developer_instructions`: the
/// thread's own developer instructions (trimmed, when there are any), then
/// the plan-mode ones, a blank line apart (Canopy's
/// `combineDeveloperInstructions`).
#[must_use]
pub fn plan_turn_instructions(base: Option<&str>, mode: ProposalMode) -> String {
    match base.map(str::trim).filter(|b| !b.is_empty()) {
        Some(base) => format!("{base}\n\n{}", mode.instructions()),
        None => mode.instructions().to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_proposal_mode_adds_its_own_last_line() {
        let optional = ProposalMode::Optional.instructions();
        let required = ProposalMode::Required.instructions();
        assert!(optional.starts_with(PLAN_MODE_DEVELOPER_INSTRUCTIONS));
        assert!(required.starts_with(PLAN_MODE_DEVELOPER_INSTRUCTIONS));
        assert!(optional.ends_with("is treated as a formal proposal."));
        assert!(
            required.contains(
                "\nYour final response must include a complete updated implementation plan"
            )
        );
        assert_eq!(ProposalMode::default(), ProposalMode::Optional);
    }

    #[test]
    fn the_threads_own_instructions_lead() {
        assert_eq!(
            plan_turn_instructions(Some("  Be brief.\n"), ProposalMode::Optional),
            format!("Be brief.\n\n{OPTIONAL}")
        );
        assert_eq!(
            plan_turn_instructions(Some(" "), ProposalMode::Required),
            REQUIRED
        );
        assert_eq!(
            plan_turn_instructions(None, ProposalMode::Optional),
            OPTIONAL
        );
    }
}
