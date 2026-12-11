# Data Quality Incident Investigator

## Build, review, deploy, and operate an AWS project with Codex

**A sequential guide from an empty folder to a deployed pipeline.** Updated 30 October 2026.

This project uses structured vibe coding: describe a business outcome, give Codex explicit requirements and boundaries, let specialist agents implement and check the work, and verify the result before release. Prompts accelerate implementation; tests, review, and observed AWS results determine whether it works.

The application validates small sensor CSV files. When data fails validation, it preserves the evidence and asks Amazon Bedrock for an incident explanation. The deterministic validator decides data quality; the model suggests investigation steps.

**Follow the numbered steps in order.** This guide uses one delivery route: feature branch → PR → reviewed merge → manually dispatched GitHub workflow → CloudFormation change-set review → explicit execution → cloud runs. All infrastructure uses native AWS CloudFormation.

### Read this before copying commands

| Label | What you do |
| --- | --- |
| **Run in your shell** | Paste the command into a normal Terminal prompt, such as `%` or `$`. |
| **Paste into Codex — Pxx** | Paste the entire text block into the interactive Codex conversation. It is a prompt, not a shell command. |
| **Inside Codex** | Enter a Codex command such as `/exit`. |
| **Do in GitHub / AWS Console / email** | Perform the stated action in that interface. |
| **Expected result / checkpoint** | Check what actually happened before continuing. |

Use **one Terminal window** for this walkthrough. A `codex ...` command opens the Codex interface in that window. Wait for the assigned work to finish, then enter `/exit` when instructed to return to the normal shell. A shell command such as `aws ...` is never entered as a chat prompt. Starting a new Codex session does not remove project files; the next prompt tells it which files to read.

Run one block at a time. If it fails, stop at that step and fix the failure. Do not paste the entire README into a shell or ask Codex to execute the whole guide unattended. Values beginning `REPLACE_` must be replaced before execution.

The commands target **macOS with zsh**, Python 3.12, a new GitHub.com repository you own, and one AWS account in **us-east-1**. The selected model is **`us.amazon.nova-2-lite-v1:0`**. AWS usage, model requests, and retained storage can incur charges; no fixed cost or completion time is assumed.

### What is included in this guide package

Extract the supplied ZIP into Downloads. Keep this structure intact:

```text
Downloads/DQ-Investigator-Guide/
├── README.md
├── Data_Quality_Incident_Investigator_BRD.docx
└── assets/
    ├── 01-aws-runtime-architecture.png
    ├── 02-codex-agent-collaboration.png
    └── 03-cloudformation-delivery-flow.png
```

The original Word document is the upstream business requirement, not a Markdown replacement. The image links below are relative so the guide remains portable when the whole folder is shared or added to a repository.

### Sequence at a glance

| Steps | Outcome |
| --- | --- |
| 1–5 | Tools, a normal AWS profile, project folder, saved settings, and verified model access. |
| 6–9 | BRD interpretation, agent instructions, Git baseline, interfaces, and a locally working application. |
| 10–12 | CloudFormation and CI code, integrated checks, PR, and reviewed main branch. |
| 13–18 | GitHub trust, bootstrap stack, repository variables, reviewed application deployment, and email confirmation. |
| 19–23 | Clean and failed batches, incident reports, technical alerts, and corrected-data reprocessing. |
| 24–25 | The subsequent code-fix release cycle and deliberate cleanup. |

The [troubleshooting appendix](#troubleshooting) is for a failed step. It is not a second installation or deployment route.

<details>
<summary>Open the complete step index</summary>

- [Step 1 — Install and verify the local tools](#step-1--install-and-verify-the-local-tools)
- [Step 2 — Create a normal named AWS CLI profile](#step-2--create-a-normal-named-aws-cli-profile)
- [Step 3 — Sign in to Codex and GitHub](#step-3--sign-in-to-codex-and-github)
- [Step 4 — Create the empty project and save its settings](#step-4--create-the-empty-project-and-save-its-settings)
- [Step 5 — Verify the selected Bedrock model before building](#step-5--verify-the-selected-bedrock-model-before-building)
- [Step 6 — Read the BRD and create the Codex foundation](#step-6--read-the-brd-and-create-the-codex-foundation)
- [Step 7 — Commit the foundation and create the GitHub repository](#step-7--commit-the-foundation-and-create-the-github-repository)
- [Step 8 — Verify the agents, agree interfaces, and implement locally](#step-8--verify-the-agents-agree-interfaces-and-implement-locally)
- [Step 9 — Install the generated package and run it locally](#step-9--install-the-generated-package-and-run-it-locally)
- [Step 10 — Generate CloudFormation and the release workflow](#step-10--generate-cloudformation-and-the-release-workflow)
- [Step 11 — Review, verify, and commit the implementation](#step-11--review-verify-and-commit-the-implementation)
- [Step 12 — Open the PR, pass checks, and merge to main](#step-12--open-the-pr-pass-checks-and-merge-to-main)
- [Step 13 — Prepare GitHub trust and bootstrap parameters](#step-13--prepare-github-trust-and-bootstrap-parameters)
- [Step 14 — Create and execute the bootstrap change set](#step-14--create-and-execute-the-bootstrap-change-set)
- [Step 15 — Set the seven GitHub repository variables](#step-15--set-the-seven-github-repository-variables)
- [Step 16 — Manually run release preparation in GitHub](#step-16--manually-run-release-preparation-in-github)
- [Step 17 — Review and execute the application change set](#step-17--review-and-execute-the-application-change-set)
- [Step 18 — Confirm email delivery and record runtime outputs](#step-18--confirm-email-delivery-and-record-runtime-outputs)
- [Step 19 — Run the first clean dataset on AWS](#step-19--run-the-first-clean-dataset-on-aws)
- [Step 20 — Submit invalid data and inspect the incident](#step-20--submit-invalid-data-and-inspect-the-incident)
- [Step 21 — Check duplicates and review three real explanations](#step-21--check-duplicates-and-review-three-real-explanations)
- [Step 22 — Verify the technical-failure alert route](#step-22--verify-the-technical-failure-alert-route)
- [Step 23 — Investigate the bad batch and submit corrected data](#step-23--investigate-the-bad-batch-and-submit-corrected-data)
- [Step 24 — Handle the next real code or infrastructure defect](#step-24--handle-the-next-real-code-or-infrastructure-defect)
- [Step 25 — Retain evidence and deliberately remove unused resources](#step-25--retain-evidence-and-deliberately-remove-unused-resources)

</details>

## Architecture: understand the three flows

### 1. AWS runtime: what happens to a CSV

![AWS runtime: explicit submission, validation, investigation, and technical alerts](assets/01-aws-runtime-architecture.png)

1. You run `scripts/run_cloud.py` with a local CSV and the application stack name.
2. The helper reads the stack outputs to find the data bucket and Step Functions state machine. It uploads a new, versioned input object and records its identity.
3. The helper explicitly calls `StartExecution`. Uploading an object by itself does not start the pipeline.
4. The **Validate Lambda** checks the file and records. It saves a quality report and, when parsing is possible, accepted and quarantined records.
5. A Step Functions **Choice** state selects the next action. PASS finishes with `release_allowed=true`; there is no model call or quality-incident email.
6. FAIL invokes the **Investigate Lambda**. It sends aggregate validation evidence to Bedrock, checks the returned structure and evidence, writes an explanation or fallback, and publishes an SNS notification.
7. A handled bad dataset can finish with workflow status `SUCCEEDED` and quality status `FAIL`: processing succeeded, but the dataset failed validation. Its accepted rows are diagnostic, not approved for downstream publication.
8. A technical crash follows a different route: terminal Step Functions status → EventBridge → SNS. The application has exactly two runtime Lambdas.

There is no dashboard, streaming ingestion, automatic data repair, or downstream publishing service in this release. CloudWatch stores scoped operational logs with seven-day retention.

### 2. Development: how the agents collaborate

![Codex coordinator and five specialist roles working in waves](assets/02-codex-agent-collaboration.png)

You supply the task and BRD. The main Codex conversation acts as coordinator and architect: it defines interfaces, assigns files, answers questions, and integrates results. Workers return changes, checks, and findings to that coordinator.

| Role | Responsibility | Primary ownership |
| --- | --- | --- |
| Coordinator / architect | Requirements, interfaces, integration, and phase boundaries | Shared contracts, scripts, package configuration, documentation |
| `builder` | Validator, investigation logic, storage adapters, Lambda handlers | `src/dq_investigator/` |
| `unit-tester` | Behavior tests and regressions | `tests/unit/` |
| `data-quality` | Dataset fixtures, accounting, quality rules, AI evidence checks | `data/samples/`, `tests/data_quality/`, `tests/ai_evaluation/` |
| `platform` | Infrastructure, release workflow, infrastructure tests | `infra/`, configuration examples, `.github/workflows/`, `tests/infrastructure/` |
| `reviewer` | Independent findings and missing evidence | No file edits |

**Five roles does not mean five simultaneous workers.** This project opens at most three worker threads at once, excluding the coordinator. Implementation uses builder + unit-tester + data-quality. Platform work follows the interface agreement; review follows an integrated implementation. Completed workers are closed before another wave needs the slots.

An agent is an active model session with instructions, context, tools, and a task. A role TOML file describes an agent; it does not run itself. A `SKILL.md` contains a reusable procedure; it is not a background process. The roles will explicitly name their required skill paths. A filename match alone does not bind a role to a skill.

Project files and commands are local; model inference is remote. AWS alerts do not automatically launch Codex. See the official [subagent documentation](https://learn.chatgpt.com/docs/agent-configuration/subagents) for the CLI controls and inheritance behavior.

### 3. Delivery: how reviewed code reaches AWS

![GitHub review, manual preparation, CloudFormation execution, and recovery](assets/03-cloudformation-delivery-flow.png)

1. A feature PR runs tests and checks without AWS deployment credentials.
2. You review and merge the PR. **Merging does not deploy this project.**
3. A one-time **bootstrap stack** provides the artifact bucket, GitHub trust, preparation role, CloudFormation execution role, and runtime permissions boundary.
4. You configure GitHub repository variables, then manually start the preparation workflow on `main`.
5. GitHub obtains temporary credentials through **OIDC**, builds immutable Lambda ZIPs, and prepares an application change set.
6. You inspect that exact change set and execute it using your local AWS profile. The GitHub role cannot execute it.
7. After deployment, you run datasets to verify the application. A subsequent code fix follows the same PR and release route; old datasets are reprocessed only when explicitly submitted again.

**Bootstrap stack:** `dq-investigator-bootstrap`. **Application stack:** `dq-investigator`. These are different stacks with different purposes. A CloudFormation *stack* groups resources. A *change set* previews a proposed stack change; creating it does not apply the change. [AWS change-set reference](https://docs.aws.amazon.com/cli/latest/reference/cloudformation/create-change-set.html).

## Step 1 — Install and verify the local tools

**Purpose:** make the required commands available before opening the project in Codex.

**Run in your shell:**

```bash
brew --version
```

If Homebrew is not installed, install it once with the [official installer](https://brew.sh/), then follow its printed **Next steps** to add it to your shell PATH:

```bash
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
```

Open a new Terminal after completing the installer's PATH instructions. Continue only when `brew --version` works.

**Run in your shell:**

```bash
brew install git gh python@3.12 awscli gitleaks
curl -fsSL https://chatgpt.com/codex/install.sh | sh
```

The second command is the official standalone Codex installer. Follow any PATH instructions it prints, then open a new Terminal. This guide uses that installer rather than a separate npm installation. [Codex CLI installation](https://learn.chatgpt.com/docs/codex/cli).

**Run in your shell:**

```bash
codex --version
git --version
gh --version
python3.12 --version
aws --version
gitleaks version
```

**Checkpoint:** every command prints a version. Python is 3.12; AWS CLI is version 2. Save the observed versions in your project verification notes later. `command not found` means installation or PATH setup is unfinished; it is not an AWS permission problem.

## Step 2 — Create a normal named AWS CLI profile

**Purpose:** authenticate your own shell commands. This guide uses **`aws configure --profile dq-dev`**, with an IAM user's access key stored locally. It does not use IAM Identity Center or SSO.

Use an authorized IAM user in the intended account, not root access keys. The user needs permission to perform the bootstrap and release actions; creating a profile does not grant permissions.

### 2.1 Obtain the local access key

**Do in AWS Console:**

1. Sign in to the intended AWS account.
2. Open **IAM → Users** and select the authorized development/deployment user.
3. If no suitable user exists, have the account administrator create one and assign the approved deployment permissions first.
4. Open **Security credentials → Access keys → Create access key**.
5. Select the CLI use case and complete the creation flow. If an approved, available key already exists for this purpose, use it rather than creating another.
6. Keep the access key ID and secret access key private. Enter them only into the AWS CLI prompts below. Do not paste them into Codex, this README, GitHub, or project configuration.

The identity needs these capabilities at the relevant phase:

| Phase | Required capability |
| --- | --- |
| Preflight | Identify the caller and invoke the selected Bedrock inference profile. |
| Bootstrap | Inspect/create the project CloudFormation stack, artifact bucket, scoped IAM roles/policies/boundary, and create or reuse the GitHub OIDC provider. |
| Release execution | Inspect and execute the project change set, inspect stack events/outputs, and pass the designated CloudFormation execution role where required. |
| Pipeline operation | Read stack outputs, inspect bucket versioning, upload project inputs, start/inspect the project's Step Functions executions, and read project reports/logs and SNS subscription state. |

Have the account administrator scope these to the project. Do not replace a denied action with an unrestricted administrator policy. The application and GitHub roles will be provisioned separately by CloudFormation. [AWS IAM-user CLI setup](https://docs.aws.amazon.com/cli/latest/userguide/cli-authentication-user.html).

### 2.2 Configure and verify the profile

**Run in your shell:**

```bash
aws configure --profile dq-dev
```

Answer the four prompts interactively:

| CLI prompt | Enter |
| --- | --- |
| AWS Access Key ID | Your IAM user's access key ID |
| AWS Secret Access Key | Its secret access key |
| Default region name | `us-east-1` |
| Default output format | `json` |

This creates local profile settings under your home directory's `.aws` folder. That folder stays outside the project. The profile name is just an alias; it is not a password. [AWS named-profile configuration](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html).

**Run in your shell:**

```bash
aws sts get-caller-identity --profile dq-dev --region us-east-1 --no-cli-pager
```

**Expected result:** your intended AWS account and IAM identity. This displays identity information, not your secret key. If the account is wrong or authentication fails, fix the profile before proceeding.

**BRD implementation decision:** section 11 of the supplied BRD assumes temporary human credentials. This walkthrough deliberately uses a standard local IAM-user profile. Record that authentication deviation in derived requirements; preserve the original DOCX. GitHub still uses temporary OIDC credentials, and runtime functions use IAM roles. No access keys enter GitHub.

## Step 3 — Sign in to Codex and GitHub

**Run in your shell:**

```bash
codex login
codex login status
```

Complete the browser sign-in with your Codex-enabled account. Codex login and AWS authentication are separate: signing into one does not sign you into the other.

**Run in your shell:**

```bash
gh auth login --hostname github.com --git-protocol https --web --scopes workflow
gh auth setup-git
gh auth status
```

Complete the GitHub browser authorization for the account that will own the repository. The additional `workflow` scope permits pushing the workflow files created later. Do not run commands that print tokens. A GitHub repository has **not** been created yet; that happens in Step 7. [GitHub CLI authentication options](https://cli.github.com/manual/gh_auth_login).

**Checkpoint:** Codex and GitHub authentication succeed. No application infrastructure exists yet.

## Step 4 — Create the empty project and save its settings

**Purpose:** establish one project directory and a repeatable way to load non-secret configuration.

### 4.1 Create the project folder

**Run in your shell:**

```bash
mkdir "$HOME/Desktop/DQ-Investigator"
```

This must be a new directory. If it already exists, stop: do not overwrite or mix it with an existing project. Use a fresh location consistently throughout the guide.

**Run in your shell:**

```bash
cd "$HOME/Desktop/DQ-Investigator"
mkdir -p docs/incoming docs/diagrams config
cp "$HOME/Downloads/DQ-Investigator-Guide/Data_Quality_Incident_Investigator_BRD.docx" docs/incoming/
cp "$HOME/Downloads/DQ-Investigator-Guide/assets/"*.png docs/diagrams/
git init -b main
```

If the package is not in Downloads, move the extracted `DQ-Investigator-Guide` folder there before copying. The project initially contains the BRD, diagrams, empty configuration directory, and local Git metadata. No generated application has been copied in.

### 4.2 Save configuration once

Replace **only** the GitHub username and notification email placeholders in the following block before running it. Keep the demonstrated project names, Region, and model throughout the walkthrough. Use an email inbox you control and will check.

**Run in your shell:**

```bash
cat > config/session.local.sh <<'SH'
export DQ_PROJECT="$HOME/Desktop/DQ-Investigator"
export DQ_PROFILE="dq-dev"
export DQ_REGION="us-east-1"
export DQ_STACK="dq-investigator"
export DQ_BOOTSTRAP_STACK="dq-investigator-bootstrap"
export DQ_MODEL_ID="us.amazon.nova-2-lite-v1:0"
export DQ_GITHUB_OWNER="REPLACE_WITH_YOUR_GITHUB_USERNAME"
export DQ_REPO="${DQ_GITHUB_OWNER}/dq-investigator"
export DQ_NOTIFICATION_EMAIL="REPLACE_WITH_YOUR_EMAIL"
export AWS_PAGER=""
SH
chmod 600 config/session.local.sh

cat > .gitignore <<'IGNORE'
.venv/
__pycache__/
.pytest_cache/
.ruff_cache/
*.egg-info/
build/
dist/
reports/
.deploy/
config/*.local.*
.env
.env.*
.aws/
*.pem
*.key
.DS_Store
IGNORE

source config/session.local.sh
git check-ignore config/session.local.sh
```

`config/session.local.sh` contains **configuration only**. Codex may read this particular file to learn the chosen names. Never add access keys, session tokens, or other credentials to it. `.gitignore` keeps local settings and generated output out of commits; Codex expands that ignore file later.

**Expected result:** `git check-ignore` prints `config/session.local.sh`. If it does not, fix the ignore rule before making a commit.

**Run in your shell:**

```bash
printf 'Profile: %s\nRegion: %s\nApplication stack: %s\nBootstrap stack: %s\nRepository: %s\nModel: %s\n' \
  "$DQ_PROFILE" "$DQ_REGION" "$DQ_STACK" "$DQ_BOOTSTRAP_STACK" "$DQ_REPO" "$DQ_MODEL_ID"
aws sts get-caller-identity --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

**Checkpoint:** no displayed value is empty or contains `REPLACE_`. Verify your email in the file as well. `DQ_STACK` is the application stack; `DQ_BOOTSTRAP_STACK` is the foundation stack.

### Returning after closing Terminal

Whenever you open a new Terminal for this project, run these two lines first:

```bash
cd "$HOME/Desktop/DQ-Investigator"
source config/session.local.sh
```

Shell variables belong to the current shell. They do not automatically survive a new Terminal window. This is why a missing Region previously produced `https://cloudformation..amazonaws.com`. The saved file avoids retyping the configuration.

## Step 5 — Verify the selected Bedrock model before building

**Purpose:** confirm account and model access independently of Lambda and the application.

**Run in your shell:**

```bash
source config/session.local.sh
aws bedrock-runtime converse \
  --profile "$DQ_PROFILE" \
  --region "$DQ_REGION" \
  --model-id "$DQ_MODEL_ID" \
  --messages '[{"role":"user","content":[{"text":"Reply with READY."}]}]' \
  --inference-config '{"maxTokens":32}' \
  --query 'output.message.content' \
  --output json \
  --no-cli-pager
```

**Expected result:** a successful model response containing `READY` or an equivalent short reply. This is a real, small model invocation.

The `us.` prefix is intentional: it selects the US inference profile for Nova 2 Lite. Do not replace it with the base ID `amazon.nova-2-lite-v1:0`; the direct on-demand invocation used in the earlier setup failed. From `us-east-1`, this profile can route to `us-east-1`, `us-east-2`, and `us-west-2`. [Nova 2 Lite model reference](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-amazon-nova-2-lite.html).

An access denial requires checking the caller's permission for the profile and destination foundation models, plus any organizational restrictions. A successful local call does not prove the later Lambda role has the same permission. The implementation prompts explicitly cover both its role and the bootstrap permissions boundary. [Inference-profile permissions](https://docs.aws.amazon.com/bedrock/latest/userguide/inference-profiles-prereq.html).

**Checkpoint:** resolve model access now. Do not continue with an unverified replacement model or change to global routing to bypass an authorization failure.

## Step 6 — Read the BRD and create the Codex foundation

**Purpose:** give the coding system durable requirements and responsibilities before implementation.

**Run in your shell — this opens Codex:**

```bash
codex --sandbox workspace-write --ask-for-approval on-request
```

If prompted to trust the project directory, confirm that it is the new directory you created and inspect the project configuration before trusting it.

`workspace-write` permits project edits within the sandbox. `on-request` allows Codex to request approval when an operation needs it; it does not mean every command is confirmed. Neither flag authorizes an AWS deployment. This guide uses the same mode throughout and scopes each task in its prompt.

### P01 — Interpret the business requirements

**Paste into Codex — P01:**

```text
Act as the coordinator and architect for this repository. Read
docs/incoming/Data_Quality_Incident_Investigator_BRD.docx, including all tables.
Use a DOCX reader or standard-library ZIP/XML parsing; do not skip the tables.
Read only the explicitly non-secret config/session.local.sh for project settings.
Do not read credential files, login caches, private keys, tokens, or environment dumps.

For this step, explain the requirements without creating application code or
accessing AWS/GitHub. Summarize FR01-FR08 and AC01-AC12, including exact input
columns, duplicate handling, timezone rules, temperature bounds, size/row limits,
file-level failures, count reconciliation, release_allowed, AI fallback,
technical errors, and correction lineage.

The implementation uses Python 3.12, native AWS CloudFormation, exactly two
runtime Lambdas, and explicit operator-started Standard workflows.
The chosen Region is us-east-1 and the model is us.amazon.nova-2-lite-v1:0.
Local human authentication uses a normal named IAM-user AWS CLI profile, not
SSO. This is an explicit implementation exception to the temporary-human-access
assumption in BRD section 11; preserve the DOCX and record the exception later.
GitHub must use OIDC, never stored AWS access keys.

Separate business requirements from implementation decisions. Report any real
ambiguity that prevents implementation. Do not claim the product is built.
```

**Checkpoint:** Codex identifies all four fields and the required 100/94/6 broken-batch outcome. It distinguishes a data-quality failure from a technical execution failure.

### P02 — Create instructions, roles, and reusable skills

**Paste into the same Codex conversation — P02:**

```text
Create the repository foundation from the original Word BRD and the decisions
in P01. This authorizes local foundation files only. Preserve the original DOCX,
the supplied diagrams, and config/session.local.sh.

Create docs/requirements.md with FR/AC traceability and the explicit local
IAM-profile authentication exception. Create docs/architecture.md,
docs/interfaces.md as an initial outline, docs/plan.md with ownership and phase
checkpoints, and README.md explaining the project and linking docs/diagrams/.

Create AGENTS.md with durable project rules: native CloudFormation only; no
credential reads/dumps; no automatic AWS/GitHub writes; synthetic data only;
honest separation of local tests, controlled model responses, and cloud evidence;
one writer per file; coordinator integration; explicit human release execution.
Do not hard-code a preparation-only prohibition that blocks later explicitly
authorized implementation prompts. Track current progress in docs/plan.md.

Expand .gitignore to exclude virtual environments, caches, build/dist, reports/,
.deploy/, config/*.local.*, credentials/caches, .env files, private keys, and
sensitive logs. Keep .codex/config.toml, custom roles, and project skills tracked.

Using the installed Codex version and current official configuration schema,
create project .codex/config.toml with agents enabled and
max_concurrent_threads_per_session = 3. Inherit the current model and reasoning
settings. Do not change personal/global configuration or weaken permissions.

Create standalone roles in .codex/agents/:
builder.toml, unit-tester.toml, data-quality.toml, platform.toml, reviewer.toml.
Use valid name, description, and developer_instructions fields. Each role must
read AGENTS.md, the relevant BRD/contract, and its named skill below before work.

Create these concise project skills with valid name/description frontmatter:
- .agents/skills/aws-project-architect/SKILL.md
- .agents/skills/unit-testing/SKILL.md
- .agents/skills/data-quality-review/SKILL.md
- .agents/skills/aws-cloudformation-release/SKILL.md
- .agents/skills/project-code-review/SKILL.md

Explicit role-to-skill mapping:
coordinator and builder -> aws-project-architect;
unit-tester -> unit-testing;
data-quality -> data-quality-review;
platform -> aws-cloudformation-release;
reviewer -> project-code-review.
Put the exact relative skill path in each role's instructions. Do not rely on
similar role and skill names to cause discovery or invocation.

Ownership: builder owns src/dq_investigator/; unit-tester tests/unit/;
data-quality data/samples/, tests/data_quality/, tests/ai_evaluation/;
platform infra/, config/*.example.json, .github/workflows/, tests/infrastructure/;
coordinator shared schemas, scripts/, package/lock files, docs, and integration.
Reviewer makes findings without editing or running mutating autofix commands.
That no-edit instruction is not a separate sandbox.

Every worker handoff states task/FR/AC IDs, owned files, changes or findings,
commands and observed results, unrun checks, interface questions, and next owner.
Workers must not recursively delegate, commit, push, merge, or deploy without
an explicit assignment. Close completed workers when their slots are needed.

Verify TOML and skill structure and explain each created file. Do not implement
src/, create AWS resources, create a remote repository, or log into services.
```

**Files created and why:**

| File or directory | Purpose |
| --- | --- |
| `AGENTS.md` | Shared repository rules read by coding agents. |
| `.codex/config.toml` | Project-level Codex settings, including worker concurrency. |
| `.codex/agents/*.toml` | Five reusable role definitions. |
| `.agents/skills/*/SKILL.md` | Five reusable procedures, explicitly referenced by the roles. |
| `docs/requirements.md` | A traceable interpretation of the original BRD. |
| `docs/architecture.md` | AWS components and data/control flow. |
| `docs/plan.md` | Phase status, ownership, and evidence still needed. |
| `README.md` | The generated application's overview, separate from this walkthrough. |

The expected concurrency settings are `[agents]`, `enabled = true`, and `max_concurrent_threads_per_session = 3`. Use the installed schema rather than obsolete examples. [Codex configuration reference](https://learn.chatgpt.com/docs/config-file/config-reference).

Skills are discovered from repository `.agents/skills/` directories. Their metadata helps selection; the procedure is read when used. Here, explicit role instructions and assignment prompts remove ambiguity about the intended skill. [Codex skills](https://learn.chatgpt.com/docs/build-skills).

**Inside Codex — after it finishes:**

```text
/exit
```

## Step 7 — Commit the foundation and create the GitHub repository

**Purpose:** establish a clean `main` baseline, then implement on a feature branch.

**Run in your shell:**

```bash
source config/session.local.sh
git config user.name "REPLACE_WITH_YOUR_COMMIT_NAME"
git config user.email "REPLACE_WITH_YOUR_GITHUB_COMMIT_EMAIL"
git status --short
git check-ignore config/session.local.sh
```

Replace the commit identity values before running. These settings apply to this repository. A GitHub-provided no-reply address can be used as the commit email. This is independent of the SNS notification email.

**Checkpoint:** only intended foundation documents, images, instructions, roles, and skills appear as untracked or modified. Local configuration must be ignored.

**Run in your shell:**

```bash
git add README.md AGENTS.md .gitignore .codex .agents docs
git diff --cached --stat
git diff --cached --check
```

Review the listed files. Then:

```bash
git commit -m "Define investigator requirements and agent workflow"
gitleaks git --redact=100 --no-banner --exit-code=1 .
```

**Checkpoint:** the commit succeeds and the redacted secret scan exits successfully. Do not push if a suspected credential is reported; fix its exposure and remove it from unpublished history first. [Gitleaks commands and redaction](https://github.com/gitleaks/gitleaks#usage).

**Run in your shell:**

```bash
gh repo create "$DQ_REPO" --private --source=. --remote=origin --push
git switch -c feature/initial-implementation
```

This command creates the private GitHub repository, sets `origin`, and pushes the foundation `main`. **You do not first create another repository manually in the browser.** If the repository name already exists, stop and resolve the name instead of overwriting a remote. [GitHub repository creation](https://cli.github.com/manual/gh_repo_create).

**Checkpoint:** GitHub contains the foundation on `main`; your local branch is `feature/initial-implementation`. There is no PR yet because the implementation has not been written.

## Step 8 — Verify the agents, agree interfaces, and implement locally

**Run in your shell — opens a fresh Codex session to load the project setup:**

```bash
codex --sandbox workspace-write --ask-for-approval on-request
```

### P03 — Verify real role and skill loading

**Paste into Codex — P03:**

```text
Read AGENTS.md, docs/requirements.md, docs/plan.md, and the project role/skill
definitions. List the instruction sources, custom roles, and skills actually
available to you. Do not confuse a file existing with a role being loaded.

Explicitly use two subagents for a read-only readiness check:
1. unit-tester reads .agents/skills/unit-testing/SKILL.md and proposes the
   highest-value behavior tests for the BRD.
2. data-quality reads .agents/skills/data-quality-review/SKILL.md and proposes
   record-accounting and AI-evidence checks.

Wait for both, reconcile their results, and close completed workers. Report
which skill each used and their actual findings. No application code yet.
If delegation is unavailable, explain the exact configuration/version issue;
do not imitate multiple agents in a single answer or claim they were spawned.
```

**Inside Codex — to inspect worker conversations:**

```text
/subagents
```

Inspect the workers and return to the coordinator before the next prompt. An assigned worker gets the task, relevant context, role instructions, accessible files, and the parent's permitted tools. It returns its findings to the coordinator; it does not need a separate shell login or AWS account.

**Checkpoint:** two actual worker tasks complete and identify the required skills. Resolve loading problems before proceeding.

### P04 — Define stable interfaces before parallel implementation

**Paste into Codex — P04:**

```text
Read AGENTS.md, the original Word BRD, and .agents/skills/aws-project-architect/SKILL.md.
Complete docs/interfaces.md and create contracts/sensor.schema.json,
contracts/quality-report.schema.json, and contracts/incident-report.schema.json.

Define the pure Python validation interface, artifact writer, AI evidence input,
Lambda request/response envelopes, and terminal workflow result. Use small S3
references and metadata in Step Functions, never the CSV body.
Freeze the execution-input envelope as schema_version="1", run_id, batch_id,
parent_run_id (nullable), and input. The input reference contains bucket, key,
version_id, sha256, and size_bytes. Use that same reference shape for report
artifacts. Terminal results expose counts with input_count/accepted_count/
rejected_count, quality_status, release_allowed, investigation_status,
quality_report_ref, and incident_artifacts (json_ref and markdown_ref for FAIL).
Provide src/dq_investigator/contracts.py with the local-only interface
validate_contract(value, schema_name, definition_name, envelope=True), including
validate_contract(event, "quality-report", "execution_input", envelope=True).
The later diagnostic commands depend on these stable names; do not rename them.

Preserve exactly event_id, sensor_id, event_time, temperature_c; trimmed required
IDs; all-occurrence duplicate rejection; timezone-aware ISO timestamps normalized
to UTC; finite temperatures from -20 to 80 inclusive; at most 10,000 records and
5 MiB; file-level failures and null counts when counting is unreliable.
Count distinct rejected records; overlapping rule counts must not be summed.
FAIL accepted records are diagnostic only. Define release_allowed explicitly.

Include run_id, batch_id, input bucket/key/version/hash/size, timestamps,
rules_version, build_commit, and optional parent_run_id. Define retry behavior
and new-run behavior without overwriting historical evidence.
Define investigation statuses NOT_REQUIRED, COMPLETE, UNAVAILABLE,
INVALID_RESPONSE; structured evidence validation; safe fallback; and notification
failure behavior. Technical failures must propagate separately from quality FAIL.

Map FR01-FR08 and AC01-AC12 to checks and output evidence. Freeze shared interfaces
before assigning writers; document ownership and unresolved questions. No AWS,
remote publishing, frontend, streaming, vector store, or automatic repair.
```

**Checkpoint:** the producer and consumer agree on field names and paths. The shared contracts are files, not just statements in the chat.

### P05 — Build the application in a bounded worker wave

**Paste into Codex — P05:**

```text
Implement the local product on feature/initial-implementation using AGENTS.md,
the original BRD, docs/interfaces.md, and the agreed schemas. This authorizes
local application and test implementation. Update docs/plan.md for this phase.

Explicitly delegate one wave, with no more than three open worker threads:
- builder: read the architect skill; own src/dq_investigator/ and the two handlers.
- unit-tester: read unit-testing; own tests/unit/ with controlled service doubles.
- data-quality: read data-quality-review; own data/samples/, tests/data_quality/,
  and tests/ai_evaluation/.
Publish concrete interfaces to all workers before they write. Workers raise
cross-owner questions to you; communicate decisions and integrate changes.
You own scripts/, shared fixtures/contracts, package metadata, locks, and docs.

Use Python 3.12 and separate pure validation, artifact I/O, evidence checking,
Bedrock adapter, and Lambda handlers. Required entry points are
dq_investigator.handlers.validate_handler and investigate_handler.
Only aggregate evidence reaches the model. Model failures and unsupported counts
produce explicit fallback statuses; no invented factual root causes.
Bound retries, reads, output size, and model timeouts. No network calls in tests.

Create pyproject.toml with dev tools pytest, ruff, cfn-lint, build, setuptools,
and wheel as needed. Create requirements.lock for the complete tested environment
and requirements-runtime.lock for Lambda dependencies only. Resolve real available
versions and pin them; do not invent versions. Document installation using the
lock followed by editable installation with no dependency re-resolution.

Create deterministic synthetic fixtures and data/samples/manifest.json:
good.csv -> 100 input / 100 accepted / 0 rejected, PASS;
broken.csv -> 100 / 94 / 6, FAIL, four missing sensor IDs and two invalid timestamps
on distinct records;
duplicates.csv -> 100 / 98 / 2, FAIL, both repeated-ID occurrences rejected;
corrected.csv -> corrected version of broken.csv, 100 / 100 / 0, PASS.
Also create timezone_offsets.csv, temperature_edges.csv, malformed/header/encoding/
limit/overlap cases, and controlled model failure and fabricated-evidence fixtures.
Record exact expected counts for every fixture in the manifest.

Implement these exact helper contracts with --help and safe argument errors:
scripts/run_local.py --input PATH --output-dir PATH --run-id ID
  Local validation and clearly labelled CONTROLLED_STUB investigation; no AWS.
scripts/run_cloud.py --input PATH --stack-name NAME --region REGION
  [--profile PROFILE] [--wait] [--parent-run-id ID]
  Resolve outputs DataBucketName, StateMachineArn, RulesVersion, BuildCommit;
  upload a new versioned input; explicitly start a NEW Standard execution; save
  reports/cloud/<run_id>/submission.json before start and execution_result.json
  after waiting. Report run_id, execution_arn, workflow_status, terminal_result.
  Include submission_record in the CLI result; the submission file contains
  event (the exact agreed execution-input envelope) and state_machine_arn.
  Verify parent execution ownership/status. Reconcile uncertain starts using
  the same identity; bounded wait; never silently submit a second execution.
scripts/collect_incident.py --execution-arn ARN --output-dir PATH --region REGION
  [--profile PROFILE]
  Collect only that run's sanitized references and scoped allowlisted log fields
  into <output-dir>/<run_id>/incident_index.json and scoped_logs.jsonl.
scripts/smoke_test.py --stack-name NAME --region REGION [--profile PROFILE]
  Explicit cloud-only helper for future checks; no execution now.
scripts/build_lambda.py --output-dir PATH --git-commit SHA
  Build validate.zip and investigate.zip for Python 3.12/Linux x86_64 from a clean
  exact Git commit, with runtime-only dependencies, schemas, build identity, and
  correct import roots. Record hashes. Never package the local Mac .venv or keys.

Do not invoke AWS, create cloud resources, push, or deploy. Run appropriate local
checks when dependencies are available; label what was not run. Preserve failing
tests and fix causes without weakening the BRD. Return actual evidence and the
files created. Close completed workers after integration.
```

**Checkpoint:** implementation files, fixtures, locks, and helper scripts exist. Claims of cloud success are not acceptable at this stage.

**Inside Codex — after completion:**

```text
/exit
```

## Step 9 — Install the generated package and run it locally

**Purpose:** verify the generated application before spending time on deployment.

**Run in your shell:**

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.lock
.venv/bin/python -m pip install --no-build-isolation --no-deps -e '.[dev]'
.venv/bin/python -m pip check
.venv/bin/python scripts/run_local.py --help
.venv/bin/python scripts/run_cloud.py --help
```

`.venv` is the project's isolated Python environment. This guide calls its interpreter explicitly, so you do not need to activate it or wonder which `python` command is running. Stop if the lock or package installation fails.

**Run in your shell:**

```bash
.venv/bin/python scripts/run_local.py \
  --input data/samples/good.csv --output-dir reports/local --run-id local-good-001

.venv/bin/python scripts/run_local.py \
  --input data/samples/broken.csv --output-dir reports/local --run-id local-broken-001

.venv/bin/python -m pytest tests/unit tests/data_quality tests/ai_evaluation -q
.venv/bin/ruff check .
```

**Expected results:** good → PASS, 100 accepted, 0 rejected; broken → FAIL, 94 accepted, 6 rejected. Both local commands can exit successfully because a detected quality incident is an expected result. Tests and lint must pass.

**Files created:** ignored `reports/local/raw/` and `reports/local/runs/` contain local input and report evidence. Open the returned report directory to inspect the quality JSON, quarantine, and readable incident report. An explanation labelled `CONTROLLED_STUB` is a test response, not a real Bedrock inference.

If a check fails, open Codex and give it the failing command and safe error category. Ask it to reproduce and fix the cause on the feature branch, then repeat the failed check. Continue only after the local gate passes.

## Step 10 — Generate CloudFormation and the release workflow

**Purpose:** describe infrastructure as reviewable code and establish the single release path.

**Run in your shell:**

```bash
codex --sandbox workspace-write --ask-for-approval on-request
```

### P06 — Implement the platform, including inference-profile support

**Paste into Codex — P06:**

```text
Read AGENTS.md, the Word BRD, requirements, interfaces, architecture, and existing
application/helper code. This phase authorizes local infrastructure and release
implementation only. Update docs/plan.md; no AWS calls or remote publishing yet.

Delegate the platform files to the platform role, which must read
.agents/skills/aws-cloudformation-release/SKILL.md. You retain ownership of
scripts/, shared contracts, documentation, and integration. Use only native AWS
CloudFormation: no Terraform, CDK, SAM CLI, or Serverless transform.

Create infra/bootstrap.yaml with ProjectName, GitHubSubject, and
ExistingOidcProviderArn parameters. It provisions a private, encrypted, versioned,
retained artifact bucket; an optional retained GitHub OIDC provider or reuse of
the supplied same-account provider; a preparation-only GitHub role; a separate
CloudFormation execution role; and a runtime permissions boundary.
Outputs must be ArtifactBucketName, GitHubDeploymentRoleArn,
CloudFormationExecutionRoleArn. Scope permissions to this project's resources.
GitHub trust must use exact subject equality for this repository's main branch
and audience sts.amazonaws.com. Accept the full immutable-ID subject format as
well as the complete legacy main-branch format, never wildcard trust. The GitHub
role cannot execute change sets, change its trust, or modify the bootstrap stack.

Create infra/app.yaml with exactly two AWS::Lambda::Function resources, native
Code.S3Bucket/Code.S3Key, Python 3.12 x86_64 runtime, the agreed handlers, private
encrypted/versioned/retained data bucket, scoped runtime roles using the bootstrap
boundary, Standard Step Functions, seven-day log groups, SNS topic/subscription,
and an EventBridge route for this workflow's FAILED/TIMED_OUT/ABORTED statuses.
Validate reads only the selected raw version; Investigate reads quality evidence,
calls Bedrock, writes explanation/fallback, and publishes SNS. It cannot read raw
CSV or accepted/quarantine rows. PASS skips Investigate. Do not convert technical
crashes into quality FAIL. Bound service retries and task/workflow timeouts.
Use identifiers and safe categories in logs and notifications, not source rows
or full model prompts. Exclude execution data from Step Functions logs.

Application parameters must be ProjectName, ArtifactBucketName, ValidateCodeKey,
InvestigateCodeKey, BedrockModelId, NotificationEmail, BuildCommit.
Outputs must include DataBucketName, StateMachineArn, NotificationTopicArn,
ValidateLogGroupName, InvestigateLogGroupName, StateMachineLogGroupName,
RulesVersion, BuildCommit, BedrockModelId. Keep infra/state-machine.asl.json and
the native template's workflow definition consistent and test that consistency.

Model support is a release requirement, not a follow-up workaround:
- config/app.example.json must use us.amazon.nova-2-lite-v1:0.
- The release helper must accept that exact inference profile; it must not reject
  all IDs starting with us. or construct a foundation-model ARN from a profile ID.
- Support this profile from us-east-1, us-east-2, and us-west-2, with clear errors
  for unsupported profile/source combinations. Our chosen source is us-east-1.
- Investigate's IAM role must allow the selected source-region/account inference
  profile ARN and amazon.nova-2-lite-v1:0 foundation-model ARNs in us-east-1,
  us-east-2, and us-west-2. The bootstrap permissions boundary must permit those
  same effective calls. Scope profile-related grants deliberately.
- Preserve separate direct-foundation-model handling where supported; fail
  clearly for the Nova 2 base ID that requires a profile.
- Test valid profile preparation, wrong-profile/wrong-region rejection, and both
  the application IAM policy and bootstrap boundary. Mocks do not prove live IAM.
Verify the current AWS inference-profile documentation for these grants.

Create config/bootstrap.example.json and config/app.example.json as AWS lists
of ParameterKey/ParameterValue objects. No credentials or real user email in
tracked examples. Keep all filled *.local.* files ignored.

Create scripts/prepare_change_set.py with this exact interface:
--stack-name NAME --parameters PATH --artifact-bucket BUCKET --cfn-role-arn ARN
--git-commit SHA --region REGION [--profile PROFILE].
Validate the parameter shape/names, ProjectName matching the stack, selected
profile support, clean exact commit, and tracked release inputs before AWS work.
Build the two Linux-compatible Lambda ZIPs from the exact commit using the
runtime lock. Upload only immutable commit-and-content-hash ZIP keys to the
artifact bucket; verify existing objects rather than overwrite different bytes.
Insert verified ArtifactBucketName, code keys, and BuildCommit into parameters.
Use TemplateBody for the native app template; enforce its API size limit.
Prepare CREATE for a confirmed absent/REVIEW_IN_PROGRESS application stack, or
UPDATE for a healthy completed stack. Refuse busy/rollback states. Distinguish
READY, NO_CHANGES, and failure. Bound waiting and preserve uncertain-operation
identity. Write sanitized .deploy/change-set.json with exact ARN, commit,
artifact hashes, type/status, and NOT_EXECUTED. NEVER execute the change set.

Create .github/workflows/ci.yml: pull_request only, credential-free tests, Ruff,
redacted secret scan, native cfn-lint, and package check.
Create .github/workflows/deploy.yml named 'Prepare reviewed change set':
workflow_dispatch only; job gated to refs/heads/main; no environment override
that changes the branch-based OIDC subject; immutable GitHub commit checkout;
repeat checks; use OIDC for the preparation role; no stored AWS keys.
Use repository variables REGION, STACK_NAME, ARTIFACT_BUCKET,
DEPLOYMENT_ROLE_ARN, CFN_ROLE_ARN, BEDROCK_MODEL_ID, NOTIFICATION_EMAIL.
Write ignored config/app.local.json inside the runner from exactly ProjectName,
BedrockModelId, NotificationEmail, using those variables. Invoke the preparation
helper and publish commit, status, artifact hashes, exact change-set ARN, and
NOT_EXECUTED in the job summary. Never execute a change set in either workflow.
Pin verified action/tool revisions; do not invent hashes or require paid actions.

Document necessary wildcard permissions, local-operator permissions, packaging,
stack outputs, first deployment, later updates, retained resources, and recovery
in docs/deployment.md. Use the normal named AWS profile for human commands; no SSO.
Run local infrastructure/helper checks. Report evidence and remaining cloud
checks, integrate owner handoffs, and close completed workers.
```

**Files created and why:**

| File | Purpose |
| --- | --- |
| `infra/bootstrap.yaml` | Foundation identities, permission ceiling, and artifact storage. |
| `infra/app.yaml` | Runtime resources and their permissions. |
| `infra/state-machine.asl.json` | The workflow states, branches, retries, and timeouts. |
| `config/*.example.json` | Trackable examples of CloudFormation parameters. |
| `scripts/build_lambda.py` | Package reviewed source for Linux Lambda. |
| `scripts/prepare_change_set.py` | Validate, package, upload, and prepare; never execute. |
| `.github/workflows/ci.yml` | Pull-request checks with no AWS deployment identity. |
| `.github/workflows/deploy.yml` | Manual release preparation on trusted `main`. |
| `tests/infrastructure/` | Template, IAM, workflow, and deployment contract checks. |
| `docs/deployment.md` | Project-specific operational reference. |

A **permissions boundary** limits the maximum effective permissions of a role. It does not grant permissions on its own. The investigation role and its boundary must both permit the selected profile's calls. Fixing only the model-name validator would leave a later AWS access failure.

**Inside Codex — after completion:**

```text
/exit
```

**Run in your shell:**

```bash
.venv/bin/python -m pip install -r requirements.lock
.venv/bin/python -m pip install --no-build-isolation --no-deps -e '.[dev]'
.venv/bin/python -m pip check
.venv/bin/cfn-lint infra/bootstrap.yaml infra/app.yaml
.venv/bin/python scripts/prepare_change_set.py --help
```

**Checkpoint:** templates lint successfully and the helper supports the documented arguments. Reading `--help` must not call AWS.

## Step 11 — Review, verify, and commit the implementation

**Run in your shell:**

```bash
codex --sandbox workspace-write --ask-for-approval on-request
```

### P07 — Integrate independent review and close local gaps

**Paste into Codex — P07:**

```text
Read AGENTS.md, the original BRD, requirements, and the current feature diff.
Use at most three open workers: reviewer for a no-edit review, unit-tester for
behavior/regression checks, and data-quality for accounting/AI-evidence checks.
Each must read its assigned skill. Check AC01-AC12; duplicate occurrences;
offset timestamps; finite temperature boundaries; empty/malformed/oversized
files; retry identity; notification errors; evidence fabrication; IAM boundaries;
Nova 2 inference-profile support; and safe, immutable packaging.

Have each file owner fix confirmed findings; do not weaken expected outcomes.
Run the integrated local checks, then perform a redacted secret scan of an
allowlisted project-source snapshot that excludes credential/cache/local files.
Do not read credential stores or print suspected secrets.

Check all helper arguments against --help. Inspect .gitignore and the exact
prospective commit inventory, including untracked files. No credentials, filled
local settings, reports, virtual environments, or built packages may be staged.

Create/update docs/review.md and docs/verification.md with observed commands,
exit status, requirement coverage, and PASS/FAIL/NOT RUN. Separate controlled
model tests from live Bedrock, and local tests from deployed AWS acceptance.
Create docs/pr-description.md for the implementation PR: business behavior,
design choices, checks actually run, and remaining cloud checks. Do not claim
the deployment exists or live acceptance passed. Do not commit, push, or deploy.
Close workers after integration and return the final staging checklist.
```

**Inside Codex — after completion:**

```text
/exit
```

**Run in your shell:**

```bash
.venv/bin/python -m pytest -q
.venv/bin/ruff check .
.venv/bin/cfn-lint infra/bootstrap.yaml infra/app.yaml
.venv/bin/python -m build --no-isolation
git diff --check
git status --short
```

**Checkpoint:** every check passes and the file inventory contains only intended source. A different number of tests from another implementation is not a failure; verify coverage and results, not a copied test count.

**Run in your shell:**

```bash
git add -A
git diff --cached --stat
git diff --cached --check
git diff --cached --name-only
```

Review the staged filenames. If local settings, reports, keys, or environments appear, unstage them and fix the ignore rules before proceeding.

**Run in your shell — after staging review:**

```bash
git commit -m "Implement data quality investigation and reviewed AWS delivery"
gitleaks git --redact=100 --no-banner --exit-code=1 .
git status --short
```

**Checkpoint:** secret scan passes and Git status is clean. This is a local commit, not a deployment.

## Step 12 — Open the PR, pass checks, and merge to main

**Run in your shell:**

```bash
source config/session.local.sh
git push -u origin feature/initial-implementation
gh pr create \
  --repo "$DQ_REPO" \
  --base main \
  --head feature/initial-implementation \
  --title "Implement Data Quality Incident Investigator" \
  --body-file docs/pr-description.md
gh pr checks --repo "$DQ_REPO" --watch
```

The PR starts `ci.yml`. It does not need AWS keys or bootstrap resources. If checks have not appeared immediately, wait briefly and repeat the read-only checks command.

### P08 — Only if a PR check fails

Open Codex from the shell using the same launch command, then paste this recovery prompt:

```text
Read AGENTS.md and inspect the current PR's failing checks using authenticated
GitHub CLI metadata and relevant redacted logs. This authorizes reading the PR,
fixing this feature branch, running local checks, and committing/pushing that
specific correction. Do not merge or deploy.
Reproduce the failure, find its cause, and fix it through the correct file owner.
Do not weaken the BRD, remove required checks, or broaden IAM to make CI pass.
Use the smallest relevant worker assignment. Preserve all unrelated changes.
Update the verification evidence, scan for secrets with redaction, commit and
push the fix, and report the actual new check results. Never print tokens.
```

After it finishes, enter `/exit`, then run `gh pr checks --repo "$DQ_REPO" --watch` again. This is recovery for a failed gate, not an additional task when CI already passes.

**Run in your shell:**

```bash
gh pr view --repo "$DQ_REPO" --web
```

**Do in GitHub:** read the PR diff and checks, complete the required review, then merge using **Create a merge commit**. Follow the repository's review policy; an agent's review is evidence for your review, not a replacement for a required human approver. Do not merge a red check.

**Run in your shell — after GitHub shows the PR is merged:**

```bash
git switch main
git pull --ff-only origin main
git status --short
git log -1 --oneline
```

**Checkpoint:** your local `main` contains the merged implementation and is clean. **Yes, merge before the bootstrap/release steps below. No deployment was triggered by that merge.** `deploy.yml` must be present on `main` for its manual dispatch route.

## Step 13 — Prepare GitHub trust and bootstrap parameters

**Purpose:** tell AWS exactly which GitHub repository and branch may prepare releases.

**Run in your shell:**

```bash
source config/session.local.sh
mkdir -p reports/setup .deploy
aws sts get-caller-identity --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

Verify the account again before creating any identity resources.

### 13.1 Set an explicit OIDC subject format for the new repository

This guide uses **immutable owner and repository IDs** in the OIDC subject. Set that format explicitly on the new repository you created in Step 7, rather than guessing its creation-date default. Do not apply this setup command to an unrelated existing repository with established cloud integrations.

**Run in your shell:**

```bash
gh api --method PUT "repos/$DQ_REPO/actions/oidc/customization/sub" \
  -H "X-GitHub-Api-Version: 2026-03-10" \
  -F use_default=true \
  -F use_immutable_subject=true

gh api "repos/$DQ_REPO/actions/oidc/customization/sub" \
  -H "X-GitHub-Api-Version: 2026-03-10" \
  > reports/setup/github-oidc.json

gh api "repos/$DQ_REPO" \
  --jq '{id: .id, name: .name, owner: {login: .owner.login, id: .owner.id}}' \
  > reports/setup/github-repository.json
```

These commands configure and read repository metadata. They do not request or print an OIDC token. If the update fails, stop and resolve repository permissions. [GitHub OIDC settings API](https://docs.github.com/en/rest/actions/oidc#set-the-customization-template-for-an-oidc-subject-claim-for-a-repository).

The resulting main-branch subject has this form:

```text
repo:OWNER@OWNER_ID/REPO@REPO_ID:ref:refs/heads/main
```

The exact capitalization, names, IDs, branch, and audience must match the trust policy. The deployment job must not add a GitHub Environment that changes this subject. [GitHub immutable subject claims](https://docs.github.com/en/actions/reference/security/oidc#immutable-subject-claims).

### 13.2 Prepare the parameters without creating resources

**Run in your shell:**

```bash
codex --sandbox workspace-write --ask-for-approval on-request
```

### P09 — Inspect the foundation and write the local parameter file

**Paste into Codex — P09:**

```text
Read AGENTS.md, docs/deployment.md, infra/bootstrap.yaml, the two ignored
reports/setup/github-*.json metadata files, and non-secret config/session.local.sh.
This stage authorizes read-only AWS/GitHub inspection using the configured
profile and repository, plus writing local setup evidence. It does not authorize
resource creation, provider changes, change-set creation/execution, or login.

Verify the actual GitHub OIDC settings after the explicit immutable-subject setup.
Derive the exact main-branch subject from the observed owner/repository names
and numeric IDs. Confirm the deployment job's audience is sts.amazonaws.com and
it has no subject-changing environment. Never request or print a full OIDC token.

Inspect whether this AWS account already has the
token.actions.githubusercontent.com OIDC provider. If it exists, verify its URL,
same-account ARN, and sts.amazonaws.com audience; reuse its ARN through
ExistingOidcProviderArn. Do not create a duplicate or change a shared provider.
If no provider exists, document that observation and set the parameter to an
empty string so the reviewed bootstrap template can create it later.
An access-denied or uncertain lookup is not evidence that a provider is absent.

Inspect the exact bootstrap and application stack names. The main walkthrough
expects neither stack to exist. Report any existing state, including an empty
REVIEW_IN_PROGRESS shell, and stop before recommending CREATE in that case.

Create config/bootstrap.local.json from the example with exactly the confirmed
ProjectName, GitHubSubject, and ExistingOidcProviderArn. No credentials. Verify
the file is ignored. Read and explain the bootstrap permissions, artifact bucket,
preparation role, CloudFormation role, runtime boundary, retained resources, and
the selected Nova 2 profile/destination-model grants.
Write a sanitized reports/setup/bootstrap-review.md stating observed account,
Region, repository subject, provider reuse/creation decision, stack existence,
and any unresolved permissions. Do not claim a deployment occurred.
```

**Expected result:** a filled, ignored `config/bootstrap.local.json` and an explicit bootstrap review. For a new foundation, both stack names are absent and provider creation or reuse is resolved.

**Inside Codex:**

```text
/exit
```

**Run in your shell:**

```bash
git check-ignore config/bootstrap.local.json
.venv/bin/python -m json.tool config/bootstrap.local.json
git status --short
```

The JSON is a **list**, not a single dictionary. Its three entries use `ParameterKey` and `ParameterValue`. These are non-secret setup values; do not add AWS access keys. Git must remain clean.

## Step 14 — Create and execute the bootstrap change set

**Purpose:** provision the foundation once, using your local AWS identity.

Proceed with this CREATE sequence **only after Step 13 confirms a new bootstrap stack**. Existing or failed stacks need the [existing-stack recovery instructions](#existing-stacks), not a blind repeat of CREATE.

### 14.1 Prepare the proposed change

**Run in your shell:**

```bash
source config/session.local.sh
DQ_BOOTSTRAP_CHANGE_SET_ARN=$(aws cloudformation create-change-set \
  --stack-name "$DQ_BOOTSTRAP_STACK" \
  --change-set-name "bootstrap-$(date -u +%Y%m%dT%H%M%SZ)" \
  --change-set-type CREATE \
  --template-body file://infra/bootstrap.yaml \
  --parameters file://config/bootstrap.local.json \
  --capabilities CAPABILITY_NAMED_IAM \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  --query Id --output text) && \
  printf '%s\n' "$DQ_BOOTSTRAP_CHANGE_SET_ARN" > .deploy/bootstrap-change-set-arn.txt
```

`$(...)` stores the returned change-set ARN in a variable. The file preserves that exact ARN if you reopen Terminal. **If the command reports an error, stop; do not use an old saved ARN.**

**Run in your shell:**

```bash
DQ_BOOTSTRAP_CHANGE_SET_ARN=$(cat .deploy/bootstrap-change-set-arn.txt)
aws cloudformation wait change-set-create-complete \
  --change-set-name "$DQ_BOOTSTRAP_CHANGE_SET_ARN" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation describe-change-set \
  --change-set-name "$DQ_BOOTSTRAP_CHANGE_SET_ARN" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

**Expected result:** change-set `Status=CREATE_COMPLETE`, `ExecutionStatus=AVAILABLE`, and the intended bootstrap stack name. The stack itself may be `REVIEW_IN_PROGRESS`; that does not mean resources are deployed.

Read the resource additions and the policies explained in Step 13. `CAPABILITY_NAMED_IAM` acknowledges named IAM resources; it does not grant your user additional permission.

### 14.2 Execute only after review

**Run in your shell — this creates AWS resources:**

```bash
aws cloudformation execute-change-set \
  --change-set-name "$DQ_BOOTSTRAP_CHANGE_SET_ARN" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation wait stack-create-complete \
  --stack-name "$DQ_BOOTSTRAP_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation describe-stacks \
  --stack-name "$DQ_BOOTSTRAP_STACK" \
  --query 'Stacks[0].{Status:StackStatus,Outputs:Outputs}' \
  --output json --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

**Checkpoint:** stack status is `CREATE_COMPLETE`. Its outputs include `ArtifactBucketName`, `GitHubDeploymentRoleArn`, and `CloudFormationExecutionRoleArn`. The runtime application has still not been deployed.

## Step 15 — Set the seven GitHub repository variables

**Purpose:** provide the preparation workflow with configuration. The earlier prompts created the workflow; they did not automatically set repository variables.

First read the bootstrap outputs into a local file. Then create a small shell file containing the three non-secret values used below.

**Run in your shell:**

```bash
source config/session.local.sh
aws cloudformation describe-stacks \
  --stack-name "$DQ_BOOTSTRAP_STACK" \
  --query 'Stacks[0].Outputs' --output json \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  > reports/setup/bootstrap-outputs.json
```

**Run in your shell — after the AWS command succeeds:**

```bash
.venv/bin/python - <<'PY'
import json
import shlex
from pathlib import Path

outputs = {item['OutputKey']: item['OutputValue']
           for item in json.loads(Path('reports/setup/bootstrap-outputs.json').read_text())}
mapping = {
    'DQ_ARTIFACT_BUCKET': 'ArtifactBucketName',
    'DQ_GITHUB_ROLE_ARN': 'GitHubDeploymentRoleArn',
    'DQ_CFN_ROLE_ARN': 'CloudFormationExecutionRoleArn',
}
lines = []
for variable, output_key in mapping.items():
    value = outputs.get(output_key)
    if not value or value == 'None':
        raise SystemExit(f'Missing bootstrap output: {output_key}')
    lines.append(f'export {variable}={shlex.quote(value)}\n')
path = Path('config/release.local.sh')
path.write_text(''.join(lines))
path.chmod(0o600)
print('Saved three non-secret bootstrap output values.')
PY
```

**Checkpoint:** the conversion prints its success message. If it fails, stop; do not load an old output file or set repository variables from missing values.

**Run in your shell:**

```bash
source config/release.local.sh
gh variable set REGION --body "$DQ_REGION" --repo "$DQ_REPO"
gh variable set STACK_NAME --body "$DQ_STACK" --repo "$DQ_REPO"
gh variable set ARTIFACT_BUCKET --body "$DQ_ARTIFACT_BUCKET" --repo "$DQ_REPO"
gh variable set DEPLOYMENT_ROLE_ARN --body "$DQ_GITHUB_ROLE_ARN" --repo "$DQ_REPO"
gh variable set CFN_ROLE_ARN --body "$DQ_CFN_ROLE_ARN" --repo "$DQ_REPO"
gh variable set BEDROCK_MODEL_ID --body "$DQ_MODEL_ID" --repo "$DQ_REPO"
gh variable set NOTIFICATION_EMAIL --body "$DQ_NOTIFICATION_EMAIL" --repo "$DQ_REPO"
gh variable list --repo "$DQ_REPO"
```

**Checkpoint:** all seven variables exist and their values match the chosen account, Region, stacks, model, and email. `STACK_NAME` is `dq-investigator`, never the bootstrap name. `BEDROCK_MODEL_ID` retains its `us.` prefix.

These are **repository Actions variables**, not secrets and not your local shell variables. The two sets must be connected explicitly; the commands above do that. Do not add `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` to GitHub. OIDC supplies temporary credentials during the workflow.

**You do not manually create `config/app.local.json` for this release path.** The GitHub workflow writes it inside its runner from `STACK_NAME`, `BEDROCK_MODEL_ID`, and `NOTIFICATION_EMAIL`. The preparation helper supplies artifact and commit parameters from verified build outputs.

## Step 16 — Manually run release preparation in GitHub

**Purpose:** build reviewed code and prepare an application change set. This step still does not execute the application deployment.

**Run in your shell:**

```bash
source config/session.local.sh
gh workflow run deploy.yml --ref main --repo "$DQ_REPO"
gh run list \
  --workflow deploy.yml --branch main --event workflow_dispatch \
  --limit 5 --repo "$DQ_REPO" \
  --json databaseId,headSha,status,conclusion,url
```

The first command dispatches exactly one preparation run. If the new run is not yet listed, repeat **only** `gh run list` after a short wait. Do not repeatedly dispatch the workflow. [GitHub manual workflow command](https://cli.github.com/manual/gh_workflow_run).

Copy the `databaseId` belonging to the run you just started and replace the placeholder below.

**Run in your shell:**

```bash
export DQ_WORKFLOW_RUN_ID="REPLACE_WITH_THE_NEW_RUN_DATABASE_ID"
printf '%s\n' "$DQ_WORKFLOW_RUN_ID" > .deploy/workflow-run-id.txt
gh run watch "$DQ_WORKFLOW_RUN_ID" --exit-status --repo "$DQ_REPO"
```

**Checkpoint:** the run succeeds. If it fails, use the exact failed step and the troubleshooting appendix; do not advance to execution.

**Run in your shell:**

```bash
gh run view "$DQ_WORKFLOW_RUN_ID" --repo "$DQ_REPO" --web
```

**Do in GitHub:** open the run summary and find:

| Summary field | Required meaning |
| --- | --- |
| Commit | The immutable main-branch revision checked out by this run. |
| Status | `READY` for a change set that can be reviewed. |
| Exact change-set ARN | The application change set prepared by this run. |
| Artifact hashes | The identities of the two uploaded Lambda ZIPs. |
| Execution | `NOT_EXECUTED`. |

`NO_CHANGES` is a successful no-op preparation, not an executable release. A first deployment should normally be `READY`. Do not run the local `prepare_change_set.py` as another preparation route; GitHub has already performed that work.

## Step 17 — Review and execute the application change set

**Purpose:** turn the reviewed release proposal into runtime infrastructure.

### 17.1 Save and inspect the exact target

Copy the **application** change-set ARN from the successful workflow summary. This is different from the bootstrap ARN saved in Step 14.

**Run in your shell:**

```bash
source config/session.local.sh
export DQ_CHANGE_SET_ARN="REPLACE_WITH_THE_APPLICATION_CHANGE_SET_ARN"
printf '%s\n' "$DQ_CHANGE_SET_ARN" > .deploy/application-change-set-arn.txt

aws cloudformation describe-change-set \
  --change-set-name "$DQ_CHANGE_SET_ARN" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  --output json > .deploy/application-change-set.json

DQ_WORKFLOW_RUN_ID=$(cat .deploy/workflow-run-id.txt)
gh run view "$DQ_WORKFLOW_RUN_ID" --repo "$DQ_REPO" \
  --json headSha --jq .headSha > .deploy/release-commit.txt
```

Do not continue if a read failed. The JSON is local release evidence and remains ignored.

**Run in your shell:**

```bash
codex --sandbox workspace-write --ask-for-approval on-request
```

### P10 — Review the prepared release

**Paste into Codex — P10:**

```text
Read AGENTS.md, the reviewed infrastructure, docs/deployment.md, and the ignored
.deploy/application-change-set.json, .deploy/release-commit.txt, and
config/session.local.sh. Read-only AWS/GitHub inspection for this exact release
is authorized. Do not create/recreate or execute a change set or modify AWS.

Verify the change set belongs to the configured application stack/account/Region,
not the bootstrap stack. Verify Status CREATE_COMPLETE and ExecutionStatus
AVAILABLE, the designated CloudFormation execution role, and BuildCommit equal
to the selected GitHub workflow's head SHA. Inspect the change set's submitted
template/parameters and immutable artifact keys; do not assume a local template
is identical if the local checkout differs. Explain additions, replacements,
IAM grants/boundary, profile/destination-model permissions, retention, and
notification setup. Avoid printing email values, credentials, or full tokens.

Write reports/setup/application-release-review.md with exact identifiers,
observed checks, unresolved issues, and whether the human review can proceed.
This is review assistance, not execution approval. Do not deploy.
```

**Checkpoint:** review findings are resolved. You understand the resources and permissions that will be created. Review the same ARN, not a newly generated replacement. For this first deployment the application stack may be `REVIEW_IN_PROGRESS` and its changes are additions.

**Inside Codex:**

```text
/exit
```

### 17.2 Execute the reviewed application change set

**Run in your shell — only after your release review:**

```bash
source config/session.local.sh
DQ_CHANGE_SET_ARN=$(cat .deploy/application-change-set-arn.txt)
aws cloudformation execute-change-set \
  --change-set-name "$DQ_CHANGE_SET_ARN" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation wait stack-create-complete \
  --stack-name "$DQ_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation describe-stacks \
  --stack-name "$DQ_STACK" \
  --query 'Stacks[0].{Status:StackStatus,Outputs:Outputs}' \
  --output json --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

**Checkpoint:** the application stack is `CREATE_COMPLETE` and contains the required outputs. This is the point where the first application deployment has finished. The later-update waiter appears only in Step 24, where an update actually occurs.

## Step 18 — Confirm email delivery and record runtime outputs

**Purpose:** make notifications usable and identify the deployed resources before running data.

**Do in your email inbox:** find the SNS subscription-confirmation message and choose **Confirm subscription**. Check spam if necessary. Confirm only the subscription you just configured. An unconfirmed email subscription cannot deliver the incident alerts. [SNS email subscription guidance](https://docs.aws.amazon.com/sns/latest/dg/sns-email-notifications.html).

**Run in your shell:**

```bash
aws cloudformation describe-stacks \
  --stack-name "$DQ_STACK" --query 'Stacks[0].Outputs' --output json \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  > reports/setup/application-outputs.json

DQ_TOPIC_ARN=$(aws cloudformation describe-stacks \
  --stack-name "$DQ_STACK" \
  --query 'Stacks[0].Outputs[?OutputKey==`NotificationTopicArn`].OutputValue | [0]' \
  --output text --profile "$DQ_PROFILE" --region "$DQ_REGION")

aws sns list-subscriptions-by-topic \
  --topic-arn "$DQ_TOPIC_ARN" \
  --query 'Subscriptions[].{Protocol:Protocol,SubscriptionArn:SubscriptionArn}' \
  --output table --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

**Checkpoint:** the email subscription has an ARN rather than `PendingConfirmation`. The output file includes `DataBucketName`, `StateMachineArn`, `BuildCommit`, `RulesVersion`, and the model/log/topic outputs.

| Resource | What it contains or does |
| --- | --- |
| Bootstrap artifact bucket | Immutable Lambda release ZIPs, not input datasets. |
| Application data bucket | `raw/<batch_id>/input.csv` and `runs/<run_id>/` results. |
| Application state machine | The Validate → Choice → optional Investigate workflow. |
| SNS topic | Quality-incident and terminal technical-failure notifications. |
| Three log groups | Validate, Investigate, and Step Functions operational logs. |

You have finished deployment setup. The next steps run the **data pipeline**, which is separate from the GitHub **release pipeline**.

## Step 19 — Run the first clean dataset on AWS

**Purpose:** verify the deployed PASS path.

**Run in your shell:**

```bash
source config/session.local.sh
mkdir -p reports/cloud
.venv/bin/python scripts/run_cloud.py \
  --input data/samples/good.csv \
  --stack-name "$DQ_STACK" \
  --profile "$DQ_PROFILE" \
  --region "$DQ_REGION" \
  --wait > reports/cloud/good-result.json
```

Wait for the command to finish. The output is saved to a file so subsequent steps can use its exact identifiers.

**Run in your shell — after successful completion:**

```bash
.venv/bin/python -m json.tool reports/cloud/good-result.json
```

**Expected result:**

| Field | Value |
| --- | --- |
| `workflow_status` | `SUCCEEDED` |
| `terminal_result.quality_status` | `PASS` |
| `terminal_result.counts.input_count` | `100` |
| `terminal_result.counts.accepted_count` | `100` |
| `terminal_result.counts.rejected_count` | `0` |
| `terminal_result.release_allowed` | `true` |
| `terminal_result.investigation_status` | `NOT_REQUIRED` |

**Why is `--stack-name` needed?** The helper reads `DataBucketName`, `StateMachineArn`, `RulesVersion`, and `BuildCommit` from this application stack. It uses those values to upload to the correct bucket, start the correct workflow, and record the deployed version. It does not redeploy the stack. Passing `dq-investigator-bootstrap` here is wrong because it does not expose the runtime outputs.

**What `--wait` means:** the helper waits for this execution's result within its bounded timeout. It does not wait forever. Without it, a successful command would confirm submission rather than completed processing.

**Do in AWS Console:** select **us-east-1 → Step Functions → State machines**, open the machine named by the stack's `StateMachineArn`, and select the execution matching `execution_arn` in the result. Follow Validate → Choice → PASS. There should be no Investigate task on this route.

**Files created:** `reports/cloud/<run_id>/submission.json` records the submitted input reference, and `execution_result.json` records the result. In S3, the input is under `raw/<batch_id>/input.csv` and reports are under `runs/<run_id>/`.

**Checkpoint:** all counts match, AI is skipped, and no quality-incident email is sent for this clean run. `release_allowed=true` is a quality decision; the project does not include an additional publishing system.

## Step 20 — Submit invalid data and inspect the incident

**Purpose:** verify validation failure, real model inference, report storage, and the quality notification.

**Run in your shell:**

```bash
.venv/bin/python scripts/run_cloud.py \
  --input data/samples/broken.csv \
  --stack-name "$DQ_STACK" \
  --profile "$DQ_PROFILE" \
  --region "$DQ_REGION" \
  --wait > reports/cloud/broken-result.json
```

**Run in your shell — after successful completion:**

```bash
.venv/bin/python -m json.tool reports/cloud/broken-result.json
```

**Expected result:**

| Field | Value |
| --- | --- |
| Workflow status | `SUCCEEDED`, because the quality incident was handled |
| Quality status | `FAIL` |
| Input / accepted / rejected | `100 / 94 / 6` |
| Release allowed | `false` |
| Investigation status | `COMPLETE` when the real response passes evidence checks |
| Rule failures | Four missing sensor IDs; two invalid timestamps; six unique rejected records |

`UNAVAILABLE` or `INVALID_RESPONSE` means fallback handling worked, but a successful real-AI acceptance check has not passed. Investigate the cause instead of calling the fallback a successful model explanation.

**Do in AWS Console:** inspect this execution and follow the FAIL branch to Investigate. In its output, identify `quality_report_ref` and the two `incident_artifacts` references. These include object versions, so they identify the evidence for this specific execution.

**Do in email:** confirm receipt of a quality-incident notification and match its run ID. An SNS publish result alone does not prove email receipt.

**Expected S3 files for this parsed bad dataset:**

```text
runs/<run_id>/
├── quality_report.json
├── accepted.csv
├── quarantine.jsonl
├── incident_report.json
└── incident_report.md
```

The 94 accepted records are useful for diagnosis, but the **batch remains unreleasable**. Do not discard the original broken file or edit its old reports. File-level incidents such as unparseable CSV may legitimately have no row outputs.

## Step 21 — Check duplicates and review three real explanations

**Purpose:** demonstrate duplicate handling and satisfy the BRD's requirement to inspect multiple real model explanations.

The explicit runs in Steps 19–21 are this guide's cloud smoke sequence. Do not also run `scripts/smoke_test.py` for the same demonstration; that helper would submit another set of executions and a separate model call.

**Run in your shell:**

```bash
.venv/bin/python scripts/run_cloud.py \
  --input data/samples/duplicates.csv \
  --stack-name "$DQ_STACK" --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  --wait > reports/cloud/duplicates-result.json
```

Check that the duplicate execution completed successfully before starting the next one.

**Run in your shell:**

```bash
.venv/bin/python scripts/run_cloud.py \
  --input data/samples/temperature_edges.csv \
  --stack-name "$DQ_STACK" --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  --wait > reports/cloud/temperature-result.json
```

Stop if either command fails. Both are intentional new inputs and can produce notifications.

**Checkpoint:** duplicate input → 100 input, 98 accepted, 2 rejected, FAIL. Both occurrences of the repeated ID are rejected. Temperature results must match the exact expectations in your generated `data/samples/manifest.json`, including rejection of nonfinite and out-of-range values and acceptance of the -20/80 boundaries.

### Download the exact report versions for inspection

The following read-only AWS script downloads the deterministic report and both incident reports for the three failed batches. It does not fetch raw or quarantined records, run a new pipeline, or call Bedrock.

**Run in your shell:**

```bash
.venv/bin/python - <<'PY'
import hashlib
import json
import os
from pathlib import Path
import boto3

session = boto3.Session(profile_name=os.environ['DQ_PROFILE'],
                        region_name=os.environ['DQ_REGION'])
s3 = session.client('s3')
for label in ('broken', 'duplicates', 'temperature'):
    result = json.loads(Path(f'reports/cloud/{label}-result.json').read_text())
    if result.get('workflow_status') != 'SUCCEEDED':
        raise SystemExit(f'{label}: no successful terminal workflow result')
    terminal = result['terminal_result']
    if terminal['quality_status'] != 'FAIL':
        raise SystemExit(f'{label}: expected a quality FAIL for explanation review')
    references = {
        'quality_report.json': terminal['quality_report_ref'],
        'incident_report.json': terminal['incident_artifacts']['json_ref'],
        'incident_report.md': terminal['incident_artifacts']['markdown_ref'],
    }
    folder = Path('reports/cloud/evidence') / label
    folder.mkdir(parents=True, exist_ok=True)
    for filename, ref in references.items():
        response = s3.get_object(Bucket=ref['bucket'], Key=ref['key'],
                                 VersionId=ref['version_id'])
        body = response['Body'].read()
        if hashlib.sha256(body).hexdigest() != ref['sha256']:
            raise SystemExit(f'{label}: report digest mismatch')
        (folder / filename).write_bytes(body)
    print(label, result['run_id'], terminal['investigation_status'], str(folder))
PY
```

**Do locally:** open each downloaded `incident_report.md` and its paired `quality_report.json` in your editor. For all three explanations check:

1. Observations match the deterministic rule IDs and counts.
2. Possible causes are presented as hypotheses, not proven upstream faults.
3. Recommended checks are concrete and do not claim a repair already happened.
4. No invented sensors, business impact, or raw records appear.
5. The report acknowledges uncertainty and links to the correct run evidence.

These are real model-output reviews only when the investigation status is `COMPLETE` and the deployed adapter actually used Bedrock. Fallbacks and controlled local stubs do not count as three accepted model explanations.

**Run in your shell:**

```bash
codex --sandbox workspace-write --ask-for-approval on-request
```

### P11 — Record cloud evidence without overstating acceptance

**Paste into Codex — P11:**

```text
Read AGENTS.md, the BRD acceptance criteria, docs/verification.md, the fixture
manifest, reports/cloud/*-result.json, and the three downloaded evidence folders.
Read-only AWS checks of these exact executions are authorized with the configured
profile. Do not start more executions, invoke Bedrock, deploy, or send messages.

Verify observed status/counts, artifact identity, input versions/digests,
rules/build identity, and real versus controlled inference. Read each execution's
start/stop timestamps and calculate duration against the 120-second pilot target.
Record deviations honestly; a target is not a production SLA.

Create reports/cloud/acceptance.md with a table for AC01-AC12 that separates local
evidence, cloud evidence, and missing checks. Include the three explanation
review rows with human-review and email-receipt fields initially NOT_CONFIRMED.
Only the human can confirm those observations; do not infer them from API success
or your own review. Include exact run IDs and safe report references, not secrets
or source rows. Do not mark the complete product accepted if required cases or
the code-fix/redeployment cycle remain unverified.
```

**Inside Codex:**

```text
/exit
```

**Do locally:** fill in your own explanation-review and email-receipt observations in `reports/cloud/acceptance.md`. This file is local evidence and stays ignored. Any later committed verification summary must be sanitized and reviewed.

## Step 22 — Verify the technical-failure alert route

**Purpose:** distinguish an infrastructure/runtime error from bad data without breaking the deployed infrastructure.

This test starts one deliberately failing execution that references a **nonexistent version** of an existing synthetic input. It does not modify IAM, Lambda settings, existing S3 data, or the workflow. There are no infrastructure settings to restore afterward.

The good-run submission from Step 19 provides the valid event structure. A fresh run ID prevents the test from reusing the successful execution's identity.

**Run in your shell — creates only a local test event:**

```bash
.venv/bin/python - <<'PY'
import copy
import json
import uuid
from pathlib import Path
from dq_investigator.contracts import validate_contract

result = json.loads(Path('reports/cloud/good-result.json').read_text())
submission = json.loads(Path(result['submission_record']).read_text())
event = copy.deepcopy(submission['event'])
event['run_id'] = 'technical-' + uuid.uuid4().hex
event['parent_run_id'] = None
event['input']['version_id'] = 'missing-' + uuid.uuid4().hex
validate_contract(event, 'quality-report', 'execution_input', envelope=True)
Path('reports/cloud/technical-input.json').write_text(json.dumps(event, indent=2) + '\n')
Path('reports/cloud/technical-run-id.txt').write_text(event['run_id'] + '\n')
print('Prepared one deliberate missing-input-version test event.')
PY
```

**Checkpoint:** local schema validation succeeds. This event is intentionally not a usable dataset submission. Read its bucket/key/run ID before starting the test.

**Run in your shell — starts the deliberate failure test:**

```bash
source config/session.local.sh
DQ_MACHINE_ARN=$(aws cloudformation describe-stacks \
  --stack-name "$DQ_STACK" \
  --query 'Stacks[0].Outputs[?OutputKey==`StateMachineArn`].OutputValue | [0]' \
  --output text --profile "$DQ_PROFILE" --region "$DQ_REGION")
DQ_TECH_RUN_ID=$(cat reports/cloud/technical-run-id.txt)

aws stepfunctions start-execution \
  --state-machine-arn "$DQ_MACHINE_ARN" \
  --name "$DQ_TECH_RUN_ID" \
  --input file://reports/cloud/technical-input.json \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  --query executionArn --output text > reports/cloud/technical-execution-arn.txt
```

After the start succeeds, inspect that same execution:

```bash
DQ_TECH_EXECUTION_ARN=$(cat reports/cloud/technical-execution-arn.txt)
aws stepfunctions describe-execution \
  --execution-arn "$DQ_TECH_EXECUTION_ARN" \
  --query '{Status:status,Error:error,Start:startDate,Stop:stopDate}' \
  --output json --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

If it is still `RUNNING`, wait briefly and repeat only the describe command. Do not start another execution.

**Expected result:** terminal `FAILED` caused by the deliberate input-version read failure. Check email for the **technical** notification and match the execution ARN. The EventBridge rule, rather than the quality investigation Lambda, handles this route. [Step Functions events and EventBridge](https://docs.aws.amazon.com/step-functions/latest/dg/eventbridge-integration.html).

Record the execution and actual notification receipt in the acceptance note. Delivery is asynchronous and should be observed, not presumed. This verifies the FAILED route; it does not prove separate TIMED_OUT or ABORTED delivery, nor every possible production outage. No complete quality report is expected when the input cannot be read.

## Step 23 — Investigate the bad batch and submit corrected data

**Purpose:** complete an explicit source-data correction cycle while preserving incident history.

### 23.1 Collect only the original bad batch's evidence

**Run in your shell:**

```bash
source config/session.local.sh
DQ_FAILED_EXECUTION_ARN=$(.venv/bin/python -c \
  'import json; print(json.load(open("reports/cloud/broken-result.json"))["execution_arn"])')

.venv/bin/python scripts/collect_incident.py \
  --execution-arn "$DQ_FAILED_EXECUTION_ARN" \
  --output-dir reports/incidents \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"
```

**Files created:** `reports/incidents/<run_id>/incident_index.json` and `scoped_logs.jsonl`. The collector follows this execution and its owning stack, not every log in the account. It records references and allowlisted metadata; it is not a raw-data export.

### P12 — Classify the incident before changing code

**Run in your shell:**

```bash
codex --sandbox workspace-write --ask-for-approval on-request
```

**Paste into Codex — P12:**

```text
Read AGENTS.md, the authoritative BRD, reports/cloud/broken-result.json,
reports/cloud/evidence/broken/, and the matching reports/incidents/<run_id>/
identified by that result. Use only this sanitized evidence and synthetic samples.
Do not fetch unrelated logs, inspect credentials, or mutate AWS/GitHub.

Classify the issue as source data, application code, infrastructure, or AI output.
Use the data-quality role and its skill to compare evidence with the BRD; ask the
reviewer to challenge unsupported conclusions. Distinguish observations from
hypotheses. For broken.csv, confirm whether the four missing sensor IDs and two
invalid timestamps correctly cause FAIL with 94 accepted and 6 rejected.

If validation is correct, explain why this is a source-data correction and not a
reason to weaken rules or create a code PR. Verify corrected.csv repairs those
synthetic records and meets the same contract; preserve broken.csv and all old
reports. Do not submit the new batch yourself. If a real software defect is
observed instead, preserve the reproduction and recommend Step 24.
Write a sanitized local investigation note with the original run reference,
classification, evidence, intended correction, and what must be verified next.
```

**Inside Codex — after completion:**

```text
/exit
```

### 23.2 Submit the correction as a new linked run

For the expected bad-source case, no new GitHub deployment is necessary.

**Run in your shell:**

```bash
DQ_PARENT_RUN_ID=$(.venv/bin/python -c \
  'import json; print(json.load(open("reports/cloud/broken-result.json"))["run_id"])')

.venv/bin/python scripts/run_cloud.py \
  --input data/samples/corrected.csv \
  --parent-run-id "$DQ_PARENT_RUN_ID" \
  --stack-name "$DQ_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  --wait > reports/cloud/corrected-result.json
```

**Run in your shell — after completion:**

```bash
.venv/bin/python -m json.tool reports/cloud/corrected-result.json
```

**Expected result:** a new run ID, PASS, 100 accepted, 0 rejected, `release_allowed=true`, and `NOT_REQUIRED` investigation. The new quality report's lineage references the failed parent. The original run and S3 versions remain available.

The parent must be a completed execution in this same state machine. Do not use a GitHub Actions run number, a change-set ARN, or a run from another stack as the parent ID.

### P13 — Close the source-data incident with evidence

Open Codex with the same launch command, then paste:

```text
Read AGENTS.md, the original BRD, the broken and corrected cloud result files,
their submission records, and the local incident note. Read-only retrieval of
the two runs' exact report versions is authorized; do not start more runs.
Verify distinct run IDs, input versions/digests, parent-run lineage, deployed
commit/rules version, counts, release decision, and preserved original evidence.
Update the local incident note and reports/cloud/acceptance.md with observed
results. Label this a source-data correction. Do not claim a code fix, a new
deployment, or completion of AC12 merely because corrected data passed.
```

After completion, enter `/exit`.

**Checkpoint:** you have built and deployed the application, exercised PASS and FAIL, reviewed real AI output, checked a technical alert, and completed a source-data reprocessing cycle. The acceptance note still distinguishes verified cases from deferred cloud cases.

## Step 24 — Handle the next real code or infrastructure defect

**When this step applies:** the validator or infrastructure behaves incorrectly, rather than correctly rejecting bad source data. Do not introduce a defect into a healthy deployment simply to produce a fix PR.

Examples include valid offset timestamps being rejected, the release helper refusing a supported profile, or the Lambda role lacking the selected model permission. An AWS email does not start this work automatically. The developer chooses the incident and starts Codex.

### 24.1 Branch from current main and reproduce the defect

**Run in your shell:**

```bash
source config/session.local.sh
git status --short
git switch main
git pull --ff-only origin main
git switch -c "fix/incident-$(date -u +%Y%m%dT%H%M%SZ)"
codex --sandbox workspace-write --ask-for-approval on-request
```

Start only with a clean worktree. Preserve unfinished work instead of resetting it. Replace the two descriptive placeholders in the prompt below with a concise observed symptom and the actual local evidence directory; do not paste raw sensitive logs.

### P14 — Reproduce and fix an actual defect

**Paste into Codex — P14:**

```text
Read AGENTS.md, the original BRD, the current interfaces, and release identity.
Observed defect: REPLACE_WITH_THE_SPECIFIC_WRONG_BEHAVIOR.
Sanitized evidence directory: REPLACE_WITH_THE_LOCAL_EVIDENCE_PATH.

This authorizes local diagnosis and a correction on the current fix branch.
Use at most three workers with explicit ownership: unit-tester reproduces the
wrong behavior with a regression, builder or platform fixes its owned files,
and reviewer independently challenges the change without editing.
The coordinator owns shared-script/contract changes and integration. Each role
reads its skill. Do not alter another worker's files or recurse into delegation.

Demonstrate the regression failing before the fix and passing after it. Preserve
the BRD and expected business behavior. If evidence shows valid rejection of bad
input rather than a defect, stop the code-change path and explain that finding.
For IAM/profile fixes, inspect both the application identity policy and the
bootstrap boundary; do not solve a scope problem with unrestricted permissions.

Run the appropriate checks and produce docs/fix-pr-description.md with concrete
trigger, old/new behavior, requirement, regression evidence, affected templates,
and remaining cloud checks. State whether bootstrap.yaml also changed, because
that requires a reviewed bootstrap UPDATE before the application release.
Update verification evidence honestly. Do not commit, push, merge, or deploy.
```

After completion enter `/exit`. Run the required local tests, lint, cfn-lint, and source checks from Step 11. Review and commit the correction, then scan the unpublished history before pushing:

```bash
git add -A
git diff --cached --stat
git diff --cached --check
```

After reviewing the staged scope:

```bash
git commit -m "Fix verified investigator regression"
gitleaks git --redact=100 --no-banner --exit-code=1 .
```

**Checkpoint:** the commit succeeds and the secret scan passes. Do not push a failed scan.

**Run in your shell:**

```bash
git push -u origin HEAD
gh pr create --repo "$DQ_REPO" --base main \
  --title "Fix verified investigator regression" \
  --body-file docs/fix-pr-description.md
gh pr checks --repo "$DQ_REPO" --watch
gh pr view --repo "$DQ_REPO" --web
```

Review and merge the fix in GitHub only after checks pass. Then:

```bash
git switch main
git pull --ff-only origin main
git status --short
```

### 24.2 Update bootstrap only if its reviewed template changed

For an application-only fix, continue to 24.3. When the fix changes `infra/bootstrap.yaml`, use the [bootstrap UPDATE procedure](#bootstrap-update) before preparing the application. This is a dependency condition, not another deployment method. Recreating the bootstrap stack is not the update process.

### 24.3 Prepare a new release from the corrected commit

Repeat **Step 16** to dispatch a **new** workflow on corrected `main`. Repeat **Step 17.1 and P10** to save and review its exact new change-set ARN and commit.

Do not choose **Re-run jobs** on the old failed run after changing the code; it uses the old run's commit. A fresh dispatch selects the newly merged revision.

For this existing healthy application, the preparation helper selects UPDATE. After reviewing the new change set, execute it and use the **update waiter**:

```bash
DQ_CHANGE_SET_ARN=$(cat .deploy/application-change-set-arn.txt)
aws cloudformation execute-change-set \
  --change-set-name "$DQ_CHANGE_SET_ARN" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation wait stack-update-complete \
  --stack-name "$DQ_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation describe-stacks \
  --stack-name "$DQ_STACK" \
  --query 'Stacks[0].{Status:StackStatus,Outputs:Outputs}' \
  --output json --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

**Checkpoint:** stack is `UPDATE_COMPLETE` and `BuildCommit` matches the new release. A successful update does not rewrite historical reports.

### 24.4 Reprocess the affected input under the new code

Replace the input path and original application run ID below. Use the same synthetic regression input if the code was wrong; use corrected input only when the source data also needed correction.

```bash
export DQ_AFFECTED_INPUT="REPLACE_WITH_THE_AFFECTED_CSV_PATH"
export DQ_PARENT_RUN_ID="REPLACE_WITH_THE_ORIGINAL_APPLICATION_RUN_ID"

.venv/bin/python scripts/run_cloud.py \
  --input "$DQ_AFFECTED_INPUT" \
  --parent-run-id "$DQ_PARENT_RUN_ID" \
  --stack-name "$DQ_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  --wait > reports/cloud/regression-result.json
```

### P15 — Verify the software correction cycle

Open Codex with the usual launch command, then paste:

```text
Read AGENTS.md, the relevant BRD requirement, original incident evidence,
docs/fix-pr-description.md, the selected release commit/change-set evidence,
reports/cloud/regression-result.json, and its new submission record.
Read-only inspection of these exact AWS/GitHub references is authorized.
Verify the original failing regression, passing corrected tests, reviewed/merged
PR, actually executed change set, deployed BuildCommit, new run/input identity,
parent lineage, and expected post-fix outcome. Preserve the original incident.
Record verified evidence and gaps in the incident note and acceptance matrix.
Mark AC12 passed only if the entire observed code-fix, release, and rerun chain
is present. Do not infer deployment from a green GitHub preparation job.
Do not mutate AWS/GitHub or mark unresolved behavior as fixed.
```

After completion enter `/exit`. The same discipline applies to future incidents: inspect → reproduce → review a fix → release → explicitly rerun → verify.

## Step 25 — Retain evidence and deliberately remove unused resources

**When to do this:** after completing the runs you need, when you no longer want the runtime deployed. This is not part of every data run.

### P16 — Inventory before cleanup

**Run in your shell:**

```bash
codex --sandbox workspace-write --ask-for-approval on-request
```

**Paste into Codex — P16:**

```text
Read AGENTS.md, docs/deployment.md, the configured project/stack names, and saved
release evidence. Read-only inspection of this project's resources is authorized.
Inventory the application and bootstrap stacks, active executions, data/artifact
buckets and their versions, log groups, SNS subscription, EventBridge rule,
runtime roles/boundary, and whether the GitHub OIDC provider is shared.

Write reports/setup/cleanup-plan.md with exact identifiers and dependency order.
Preserve raw data, reports, release artifacts, and the OIDC provider by default.
Identify logs/evidence to export before deletion and any continuing storage
charges. Confirm no running execution or other application depends on resources
being removed. Explain Retain versus permanent version deletion.
Do not delete stacks, buckets, versions, roles, subscriptions, or providers.
```

After completion enter `/exit`. Review the inventory and preserve any evidence you need, including logs that stack deletion would remove. Confirm you intend to stop using this deployment before the next commands.

### Delete runtime resources while retaining the data bucket

**Run in your shell — only after the cleanup review:**

```bash
source config/session.local.sh
aws cloudformation delete-stack \
  --stack-name "$DQ_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation wait stack-delete-complete \
  --stack-name "$DQ_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"
```

If the bootstrap is no longer needed and the inventory confirms its non-retained resources are not shared, remove it **after** the application stack:

```bash
aws cloudformation delete-stack \
  --stack-name "$DQ_BOOTSTRAP_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation wait stack-delete-complete \
  --stack-name "$DQ_BOOTSTRAP_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"
```

**Expected result:** managed runtime/identity resources are removed in dependency order. The data and artifact buckets remain because their templates use `Retain`; a provider created with `Retain` also remains, and a reused provider is never owned by this stack. [CloudFormation retention behavior](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-attribute-deletionpolicy.html).

Retained S3 object versions can still incur storage charges. Permanent removal requires a separate, reviewed inventory of the exact bucket's versions and delete markers; a recursive delete of current objects is insufficient. Do not delete a shared OIDC provider. Do not assume the same resource names can be blindly recreated while retained resources still exist.

If the local IAM access key was created solely for this project and is no longer needed, deactivate/delete it through that IAM user's Security credentials page after the final authorized AWS operations. Follow the account's key-retention policy. The GitHub repository and your local source are not deleted by these stack commands.

## Reference — What the finished repository contains

This is a target structure. Codex creates these files through the preceding prompts; an empty project does not already contain the scripts.

```text
DQ-Investigator/
├── README.md                         # Application overview and diagram links
├── AGENTS.md                         # Durable coding-agent rules
├── .gitignore                        # Excludes local settings and generated evidence
├── .codex/
│   ├── config.toml                   # Project Codex configuration
│   └── agents/
│       ├── builder.toml
│       ├── unit-tester.toml
│       ├── data-quality.toml
│       ├── platform.toml
│       └── reviewer.toml
├── .agents/skills/
│   ├── aws-project-architect/SKILL.md
│   ├── unit-testing/SKILL.md
│   ├── data-quality-review/SKILL.md
│   ├── aws-cloudformation-release/SKILL.md
│   └── project-code-review/SKILL.md
├── docs/
│   ├── incoming/Data_Quality_Incident_Investigator_BRD.docx
│   ├── diagrams/                     # The three supplied PNGs
│   ├── requirements.md
│   ├── architecture.md
│   ├── interfaces.md
│   ├── plan.md
│   ├── deployment.md
│   ├── review.md
│   ├── verification.md
│   └── pr-description.md
├── contracts/
│   ├── sensor.schema.json
│   ├── quality-report.schema.json
│   └── incident-report.schema.json
├── src/dq_investigator/               # Python validator, adapters, AI checks, handlers
├── tests/
│   ├── unit/
│   ├── data_quality/
│   ├── ai_evaluation/
│   └── infrastructure/
├── data/samples/                     # Synthetic CSVs, manifest, controlled AI fixtures
├── scripts/
│   ├── run_local.py
│   ├── run_cloud.py
│   ├── collect_incident.py
│   ├── smoke_test.py
│   ├── build_lambda.py
│   └── prepare_change_set.py
├── infra/
│   ├── bootstrap.yaml
│   ├── app.yaml
│   └── state-machine.asl.json
├── config/
│   ├── bootstrap.example.json        # Tracked parameter example
│   ├── app.example.json              # Tracked parameter example
│   ├── session.local.sh              # Ignored; your non-secret settings
│   ├── release.local.sh              # Ignored; observed bootstrap output values
│   └── bootstrap.local.json          # Ignored; filled bootstrap parameters
├── .github/workflows/
│   ├── ci.yml
│   └── deploy.yml
├── pyproject.toml
├── requirements.lock
├── requirements-runtime.lock
├── .venv/                            # Ignored local Python environment
├── .deploy/                          # Ignored exact release/change-set references
└── reports/                          # Ignored local and collected AWS evidence
```

`config/app.local.json` exists in the GitHub runner during preparation. It is not a prerequisite you manually fill for this guide's release route. `setup.py` or other packaging support may also exist if required by the chosen package configuration; do not add unused scaffolding just to match a tree.

### Who creates or runs what

| Item | Responsible party in this walkthrough |
| --- | --- |
| Local IAM profile and private access-key entry | Developer in the normal shell; account administrator supplies the permitted identity. |
| BRD | Supplied upstream Word artifact, copied unchanged. |
| Roles, skills, application, tests, CloudFormation, workflows | Codex, through the ordered prompts and assigned workers. |
| Git commits, repository creation, initial PR | Developer runs the specified Git/GitHub commands after review. |
| Review and merge | Developer/reviewer in GitHub according to repository policy. |
| Bootstrap parameters | Codex prepares them from verified non-secret settings. |
| Bootstrap resource creation | Developer executes the reviewed bootstrap change set. |
| GitHub repository variables | Developer sets the seven values with the explicit CLI commands. |
| Application parameter file, ZIPs, application change set | Manually dispatched GitHub preparation workflow. |
| Application deployment | Developer executes the reviewed application change set. |
| New data execution | Developer runs `run_cloud.py`; a new upload alone is insufficient. |
| Incident detection, AI attempt, configured notification | The deployed AWS workflow. |
| Investigation and correction decision | Developer initiates Codex and decides between source correction and code fix. |

### Terms used throughout

| Term | Meaning here |
| --- | --- |
| Vibe coding | Using natural-language iteration to create and improve code, backed here by contracts, tests, and review. |
| Coordinator | The main Codex session that assigns tasks and integrates worker results. |
| Role | Reusable instructions describing a specialist's responsibility. |
| Skill | A named procedure in `SKILL.md`, optionally supported by other files. |
| Contract | Agreed field names, types, meanings, and behaviors between components. |
| Quarantine | Rejected records retained with their failure reasons. |
| Lineage | The link between an output, its input version, code/rules version, and prior run. |
| Idempotent retry | Repeating an attempt without appending duplicate logical output records. |
| Explicit rerun | A deliberate new execution with a new ID, preserving previous evidence. |
| OIDC | GitHub proves its job identity to AWS and receives temporary role credentials. |
| CloudFormation execution role | The role CloudFormation uses to manage the application resources. |
| Inference profile | Bedrock's model invocation/routing identifier; it has its own permission requirements. |
| Immutable artifact | A package addressed by reviewed commit and content hash instead of a mutable `latest.zip`. |
| Regression test | A test that reproduces a defect and verifies that the correction prevents its return. |

## Troubleshooting

Use the section for the failed step. Preserve the exact failed operation and its safe error category. Do not dump environment variables, credential files, full OIDC tokens, or unfiltered logs to diagnose a problem.

### Codex is not found or custom agents are missing

- `zsh: command not found: codex`: complete Step 1's installer PATH instructions and open a new Terminal, then verify `codex --version`.
- Custom roles missing: start Codex at the project root, check the project is trusted, and have it verify `.codex/config.toml` and `.codex/agents/*.toml` against the installed schema. Restart after the files are created.
- Skill missing: inspect its `name`/`description` frontmatter and `.agents/skills/<name>/SKILL.md` path. Verify the role's developer instructions explicitly name it. Ask the agent which file it actually read.
- Only three workers appear: that is the configured concurrency limit, not a missing-role error. Close completed workers and start the next wave.

Do not solve a configuration error by disabling the sandbox or enabling unrestricted approval bypass.

### Empty AWS variables or the invalid CloudFormation endpoint

`Invalid endpoint: https://cloudformation..amazonaws.com` usually means the Region variable was empty in that shell.

**Run in your shell:**

```bash
cd "$HOME/Desktop/DQ-Investigator"
source config/session.local.sh
printf 'Profile=%s\nRegion=%s\nStack=%s\n' "$DQ_PROFILE" "$DQ_REGION" "$DQ_STACK"
aws sts get-caller-identity --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

Resume only when the three values and account are correct. Do not use `env` or `printenv` as a diagnostic; the intended non-secret values above are sufficient.

### Model invocation says on-demand throughput is unsupported

Verify `DQ_MODEL_ID` and the GitHub `BEDROCK_MODEL_ID` both equal `us.amazon.nova-2-lite-v1:0` for this guide. The base model ID lacks the inference-profile prefix. Repeat Step 5 only after correcting the configuration.

If the local call succeeds but the deployed investigation is `UNAVAILABLE`, inspect the Lambda role, bootstrap boundary, actual deployed model value, source/destination Regions, and organization restrictions. A local IAM user and Lambda execute with different identities.

### Release preparation returns PARAMETERS_INVALID

This error occurs in the Python preparation helper's parameter validation; it is not proof of a CloudFormation failure.

1. Inspect the **commit SHA of the failed GitHub run**, not just the code currently open on your laptop.
2. Verify the runner creates an AWS list of `ParameterKey`/`ParameterValue` objects containing `ProjectName`, `BedrockModelId`, and `NotificationEmail`.
3. `ProjectName` must match `STACK_NAME`; the model and email must be valid and nonempty. Reject unknown/duplicate keys rather than silently ignoring them.
4. Verify that exact commit accepts the selected `us.amazon.nova-2-lite-v1:0` profile. An earlier helper rejected every `us.` prefix; P06 explicitly prevents that implementation error.
5. For the profile fix, verify the application IAM policy **and** the bootstrap runtime boundary. Removing the validator rejection alone is insufficient.
6. Fix through a reviewed PR. If bootstrap changed, apply its reviewed UPDATE first. Then dispatch a **new** preparation run on corrected `main`.

Do not alter a working profile ID to bypass a broken validator, hand-edit the failed runner, or rerun an old commit expecting new source code.

**Recovery prompt — open Codex and paste only when this error occurs:**

```text
Investigate the failed preparation run using its actual commit and safe error
category. Compare the workflow-written app parameter shape, repository variable
values, and that commit's load_parameters/model validation. Read AGENTS.md and
preserve unrelated work. Do not read tokens or credentials or deploy anything.
If the selected Nova 2 Lite inference profile is incorrectly rejected, reproduce
it locally and fix the helper plus application IAM and bootstrap boundary as
needed, with regression tests. Do not just remove validation. Prepare a fix branch
and reviewed diff using Step 24, including whether a bootstrap UPDATE is required.
Report local evidence separately from cloud verification. No automatic merge.
```

### OIDC cannot assume the GitHub role

Check the exact repository subject format, numeric IDs, `refs/heads/main`, and audience `sts.amazonaws.com`. Confirm the workflow ran on `main`, has `id-token: write`, and uses the expected `DEPLOYMENT_ROLE_ARN`. A GitHub Environment or customized claim format can change the subject. Inspect settings and the trust policy; never print the token itself.

If an AWS OIDC provider already exists, verify its audience and reuse its ARN. Do not create a second provider for the same URL or delete a shared provider. A trust-policy correction belongs in a reviewed bootstrap UPDATE.

### A CloudFormation operation fails

First determine which stack failed: bootstrap or application. For the application stack, inspect failed resource events:

```bash
aws cloudformation describe-stack-events \
  --stack-name "$DQ_STACK" \
  --query 'StackEvents[?contains(ResourceStatus, `FAILED`)].{Resource:LogicalResourceId,Status:ResourceStatus,Reason:ResourceStatusReason}' \
  --output table --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

For a bootstrap failure, replace the stack argument with `"$DQ_BOOTSTRAP_STACK"` for that diagnostic. Inspect locally and share only relevant redacted reasons. If change-set creation failed before resource creation, use `describe-change-set` on that exact ARN and inspect its status/reason.

`AccessDenied` during `DescribeChangeSet` can be an IAM resource-scoping mistake: authorize the action against the relevant **stack ARN**, as required by the service authorization model, rather than assuming every change-set API is scoped to a change-set ARN. Correct the template and tests through review; do not grant `cloudformation:*` on everything. [CloudFormation IAM action/resource reference](https://docs.aws.amazon.com/service-authorization/latest/reference/list_cloudformation.html).

### Existing stacks

The main walkthrough starts fresh. An already-present stack needs state-aware handling:

| Observed state | Required handling |
| --- | --- |
| Absent, confirmed by an authorized lookup | First CREATE sequence is appropriate. An access denial does not establish absence. |
| `REVIEW_IN_PROGRESS` | A CREATE proposal exists but has not necessarily created resources. Inspect its exact pending change sets before preparing or executing another. |
| `CREATE_COMPLETE` / `UPDATE_COMPLETE` | Reuse healthy outputs. Any changed template needs an UPDATE, not a new CREATE. |
| An operation is in progress | Wait for that operation; do not launch another. |
| A failed or rollback state | Diagnose the events and resource ownership. The project helper deliberately refuses these states. |

A failed initial stack can retain named resources. Deleting a stack shell and retrying may still collide with retained buckets or identities. Have Codex inspect and prepare a concrete recovery plan; do not blindly delete/recreate or remove permissions boundaries to force progress.

### Bootstrap update

Use this only for a **reviewed bootstrap template change** against an existing healthy stack. Synchronize the reviewed `main` first. This example preserves the three existing parameter values; it is not suitable if the change intentionally modifies the repository subject or provider ARN. For such a parameter change, prepare and review the specific new values instead of `UsePreviousValue` for the affected parameter.

**Run in your shell:**

```bash
source config/session.local.sh
DQ_BOOTSTRAP_UPDATE_ARN=$(aws cloudformation create-change-set \
  --stack-name "$DQ_BOOTSTRAP_STACK" \
  --change-set-name "bootstrap-update-$(date -u +%Y%m%dT%H%M%SZ)" \
  --change-set-type UPDATE \
  --template-body file://infra/bootstrap.yaml \
  --parameters \
    ParameterKey=ProjectName,UsePreviousValue=true \
    ParameterKey=GitHubSubject,UsePreviousValue=true \
    ParameterKey=ExistingOidcProviderArn,UsePreviousValue=true \
  --capabilities CAPABILITY_NAMED_IAM \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" \
  --query Id --output text) && \
  printf '%s\n' "$DQ_BOOTSTRAP_UPDATE_ARN" > .deploy/bootstrap-update-arn.txt
```

After successful creation:

```bash
aws cloudformation wait change-set-create-complete \
  --change-set-name "$DQ_BOOTSTRAP_UPDATE_ARN" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation describe-change-set \
  --change-set-name "$DQ_BOOTSTRAP_UPDATE_ARN" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

Review the exact changes. For the historical Nova 2 profile correction, the intended change includes the boundary's selected profile and destination-model permissions. Confirm there are no unexpected trust changes or retained-resource replacements. If there are no changes, do not execute the failed no-change proposal.

**Run in your shell — after review:**

```bash
DQ_BOOTSTRAP_UPDATE_ARN=$(cat .deploy/bootstrap-update-arn.txt)
aws cloudformation execute-change-set \
  --change-set-name "$DQ_BOOTSTRAP_UPDATE_ARN" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"

aws cloudformation wait stack-update-complete \
  --stack-name "$DQ_BOOTSTRAP_STACK" \
  --profile "$DQ_PROFILE" --region "$DQ_REGION"
```

Continue with the new application preparation run only after the bootstrap is healthy and `UPDATE_COMPLETE`.

### A data run fails, times out locally, or sends no email

| Symptom | Next action |
| --- | --- |
| Helper reports missing stack outputs | Use the application stack, correct account/profile, and correct Region. Confirm application deployment completed. |
| `WAIT_TIMEOUT_EXECUTION_MAY_CONTINUE` | Inspect the saved `submission.json` and its exact execution. The local wait expired; the AWS run may still continue. |
| `START_OUTCOME_UNKNOWN` | Reconcile the saved run ID/execution before submitting another batch. Do not create duplicate intentional runs to resolve an uncertain response. |
| `CLIENT_BYTE_LIMIT_EXCEEDED` | The client refused the file before upload. This is not evidence of the runtime's oversized-file handling. |
| `quality_status=FAIL`, `workflow_status=SUCCEEDED` | Expected for a handled quality incident. Read counts and `release_allowed`, not just the green execution status. |
| `UNAVAILABLE` | Inspect selected-model access, runtime permissions/boundary, bounded timeouts, and safe failure metadata. |
| `INVALID_RESPONSE` | Inspect the schema/evidence-check reason and returned incident fallback. Do not relax evidence checks to accept invented counts. |
| No incident email | Confirm subscription, recipient, run ID, SNS publish outcome, and whether this was PASS, quality FAIL, or a terminal technical failure. |
| Old input still has a FAIL report after a fix | Expected: deployment does not rewrite history. Explicitly submit a new parent-linked run. |

For an execution whose ARN you have verified, inspect status without dumping its input/output or raw cause:

```bash
export DQ_EXECUTION_ARN="REPLACE_WITH_THE_EXACT_EXECUTION_ARN"
aws stepfunctions describe-execution \
  --execution-arn "$DQ_EXECUTION_ARN" \
  --query '{Arn:executionArn,Status:status,Start:startDate,Stop:stopDate,Error:error}' \
  --output json --profile "$DQ_PROFILE" --region "$DQ_REGION" --no-cli-pager
```

### A release is unhealthy after deployment

Stop submitting new data and collect only the affected executions. A green preparation job was never proof of healthy runtime behavior. Identify the last reviewed healthy version and use a reviewed Git revert/fix PR through the same release process; do not edit Lambda code in the console or overwrite an artifact ZIP.

If CloudFormation itself is in a rollback failure state, first prepare a stack-specific recovery plan from its events. Do not launch the normal preparation helper against a state it intentionally refuses. Reprocessing remains explicit after recovery.

## Completion evidence

Keep an honest record of what you observed. The expected outcomes in this guide are not pre-filled proof of execution.

- [ ] Tools and named AWS profile verified in the intended account.
- [ ] Word BRD preserved; the local-authentication decision recorded.
- [ ] Custom agent roles and their required skills actually loaded.
- [ ] Local tests, lint, secret scan, package checks, and CloudFormation checks passed.
- [ ] Reviewed PR merged; release commit and artifact identities recorded.
- [ ] Bootstrap and application change sets reviewed and explicitly executed.
- [ ] GitHub uses OIDC; no AWS access keys or local credential files are tracked.
- [ ] Clean batch passed without an AI call or quality alert.
- [ ] Broken and duplicate batches produced the correct unique-record counts.
- [ ] Three real explanations received human evidence/uncertainty review.
- [ ] Quality notification and controlled technical-failure notification were received.
- [ ] Corrected source ran under a new ID with parent lineage; original evidence remains.
- [ ] AC01–AC12 matrix distinguishes local proof, cloud proof, and deferred cases.
- [ ] A real code-fix/redeployment cycle is evidenced before claiming AC12 complete.
- [ ] Retained resources, cleanup decisions, and remaining storage costs are recorded.

The main run sequence verifies the core deployed workflow. Local tests cover additional file/rule/fallback cases; they do not automatically prove those same cases on AWS. Separate TIMED_OUT/ABORTED routes, live fallback injection, and any unexecuted acceptance cases remain explicitly unverified until tested or accepted as documented exceptions by the responsible owners.

### Documentation verification boundary

This guide's helper names/options were checked against the reference implementation, and service-specific instructions were checked against the official references linked near the relevant steps. Writing this guide did not create a repository, log into accounts, deploy stacks, submit data, or send notifications. Codex generation can vary: each checkpoint verifies the files and behavior produced in your own repository before later steps depend on them.

