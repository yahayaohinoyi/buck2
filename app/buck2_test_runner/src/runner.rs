/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use buck2_common::sqlite::key_value_table::KeyValueSqliteTable;
use buck2_error::BuckErrorContext;
use buck2_error::BuckErrorOptionContext;
use buck2_test_api::data::ArgValue;
use buck2_test_api::data::ArgValueContent;
use buck2_test_api::data::ConfiguredTargetHandle;
use buck2_test_api::data::ExecuteResponse;
use buck2_test_api::data::ExecutionResult2;
use buck2_test_api::data::ExecutionStatus;
use buck2_test_api::data::ExecutionStream;
use buck2_test_api::data::ExternalRunnerSpec;
use buck2_test_api::data::ExternalRunnerSpecValue;
use buck2_test_api::data::RequiredLocalResources;
use buck2_test_api::data::TestResult;
use buck2_test_api::data::TestStage;
use buck2_test_api::data::TestStatus;
use buck2_test_api::grpc::TestOrchestratorClient;
use clap::Parser;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::channel::mpsc::UnboundedReceiver;
use host_sharing::HostSharingRequirements;
use parking_lot::Mutex;
use rusqlite::Connection;
use sorted_vector_map::SortedVectorMap;

use crate::config::Config;
use crate::config::EnvValue;

pub type SpecReceiver = UnboundedReceiver<ExternalRunnerSpec>;

/// Internal test runner implementation for Buck2.
///
/// This is a basic test runner intended to be used by the open-source Buck2 build
/// if no external test runner is provided. This ensures that `buck2 test` works
/// out-of-the-box for open-source users.
///
/// **This is intended for open-source use only.**
pub struct Buck2TestRunner {
    orchestrator_client: TestOrchestratorClient,
    spec_receiver: Mutex<Option<SpecReceiver>>,
    config: Config,
    /// Cases filtered out of execution, with reasons.
    ///
    /// These used to be dropped by silent `continue`s. They are retained here
    /// instead so a future `--report-log` writer can observe them without
    /// re-deriving selection. (No report log is written yet.)
    #[allow(dead_code)]
    filtered: Mutex<Vec<FilteredCase>>,
    /// Previous-run statuses, when `--result-db` is configured. `None`
    /// means every selected case runs.
    store: Option<ResultStore>,
}

/// Reason recorded for a discovered case that was never executed because it is disabled.
const FILTER_REASON_DISABLED: &str = "disabled";
/// Reason recorded for a discovered case that was skipped because its last
/// recorded status was `PASS`.
const FILTER_REASON_ALREADY_PASSED: &str = "already_passed";

/// A single discovered test case: fully-qualified `name` within `suite`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DiscoveredCase {
    suite: String,
    name: String,
}

/// A discovered case that was filtered out instead of executed.
///
/// Retained (rather than silently skipped) so a later report log can observe
/// which cases were skipped and why.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
struct FilteredCase {
    name: String,
    reason: &'static str,
}

/// How a discovered case was resolved during selection.
enum CaseSelection {
    Run,
    Filtered { reason: &'static str },
}

/// Per-target outcome: per-case statuses plus the filtered cases (with
/// reasons) retained for later observation.
struct SpecOutcome {
    statuses: Vec<TestStatus>,
    filtered: Vec<FilteredCase>,
}

/// SQLite-backed record of terminal per-case statuses across runs.
///
/// Keyed by fully-qualified case name (`Suite.Case` / python node ID), so a
/// case that passed on one run is recognised on the next.
struct ResultStore {
    table: KeyValueSqliteTable,
}

/// Canonical result-store key: parametrized python node IDs share the entry
/// of their unparametrized base (`test_x[a]` and `test_x[b]` both map to
/// `test_x`), so repeat runs of a parametrized test collapse to one row.
fn result_key(case_name: &str) -> String {
    match case_name.find('[') {
        Some(idx) => case_name[..idx].to_owned(),
        None => case_name.to_owned(),
    }
}

impl ResultStore {
    fn open(path: &str) -> buck2_error::Result<Self> {
        let connection =
            Connection::open(path).buck_error_context("Opening the result database failed")?;
        let table = KeyValueSqliteTable::new(
            "test_results".to_owned(),
            Arc::new(Mutex::new(connection)),
        );
        // `create_table` has no `IF NOT EXISTS`: a database from a previous
        // run already has the table, so only create when nothing is readable.
        if table.read_all().is_err() {
            table.create_table()?;
        }
        Ok(Self { table })
    }

    fn last_status(&self, case_name: &str) -> buck2_error::Result<Option<String>> {
        self.table.get(case_name)
    }

    fn record(&self, case_name: &str, status: &str) -> buck2_error::Result<()> {
        self.table.insert_all(
            [(result_key(case_name), status.to_owned())]
                .into_iter()
                .collect(),
        )
    }
}

/// Extra CLI flag that asks a test binary to list its cases, by test type.
///
/// Returns `None` for test types without a listing phase; those targets fall
/// back to a single whole-target execution.
fn listing_flag(test_type: &str) -> Option<&'static str> {
    match test_type {
        "gtest" => Some("--gtest_list_tests"),
        "python" => Some("--collect-only"),
        _ => None,
    }
}

/// Extra CLI arg that selects a single case for execution, by test type.
fn run_selection_arg(test_type: &str, case_name: &str) -> String {
    match test_type {
        "gtest" => format!("--gtest_filter={case_name}"),
        // Python takes the node ID positionally.
        _ => case_name.to_owned(),
    }
}

/// Parse `Listing`-stage stdout into cases, dispatched on `test_type`.
///
/// Phase-one parsing lives here (keyed on `test_type`); richer per-framework
/// output shapes land with the solver.
fn parse_listing_output(test_type: &str, stdout: &str) -> Vec<DiscoveredCase> {
    match test_type {
        "gtest" => gtest_cases_from_listing(stdout),
        "python" => python_cases_from_listing(stdout),
        _ => Vec::new(),
    }
}

/// Minimal gtest listing parse: unindented lines ending in `.` open a suite;
/// indented lines beneath are cases named `Suite.Case`. A trailing `# ...`
/// annotation on a case line is stripped.
fn gtest_cases_from_listing(stdout: &str) -> Vec<DiscoveredCase> {
    let mut cases = Vec::new();
    let mut suite = String::new();
    for line in stdout.lines() {
        if line.trim().is_empty() {
            continue;
        }
        if line.starts_with(' ') || line.starts_with('\t') {
            let case = line.trim();
            let case = case.split('#').next().unwrap_or(case).trim_end();
            if case.is_empty() || suite.is_empty() {
                continue;
            }
            cases.push(DiscoveredCase {
                suite: suite.clone(),
                name: format!("{suite}.{case}"),
            });
        } else if let Some(name) = line.trim_end().strip_suffix('.') {
            suite = name.to_owned();
        }
    }
    cases
}

/// Python listing parse: one node ID per line; the suite is the prefix
/// before the first `::` and the case is the full node ID.
///
/// Solver extension point (per task): python collection output is not parsed
/// here, so python targets take the whole-target fallback below until the
/// solver implements it. The gtest parser above is the reference shape.
fn python_cases_from_listing(_stdout: &str) -> Vec<DiscoveredCase> {
    Vec::new()
}

/// Whether a case name marks a disabled gtest case: a `DISABLED_` prefix on
/// the suite or the case component of `Suite.Case`.
fn is_disabled(case_name: &str) -> bool {
    case_name
        .split('.')
        .any(|component| component.starts_with("DISABLED_"))
}

/// Decide whether a discovered case runs or is filtered out (with a reason).
///
/// Both filtered outcomes are recorded on the run (not silently skipped) so a
/// later report log can observe them.
fn select_case(case_name: &str, last_status: Option<&str>) -> CaseSelection {
    if is_disabled(case_name) {
        CaseSelection::Filtered {
            reason: FILTER_REASON_DISABLED,
        }
    } else if last_status == Some("PASS") {
        CaseSelection::Filtered {
            reason: FILTER_REASON_ALREADY_PASSED,
        }
    } else {
        CaseSelection::Run
    }
}

/// Best-effort stdout text of an execution result.
fn execution_stdout(result: &ExecutionResult2) -> String {
    match &result.stdout {
        ExecutionStream::Inline(bytes) => String::from_utf8_lossy(bytes).into_owned(),
    }
}

fn listing_succeeded(result: &ExecutionResult2) -> bool {
    matches!(
        result.status,
        ExecutionStatus::Finished { exitcode: 0 }
    )
}

fn verbatim_arg(arg: &str) -> ArgValue {
    ArgValue {
        content: ArgValueContent::ExternalRunnerSpecValue(ExternalRunnerSpecValue::Verbatim(
            arg.to_owned(),
        )),
        format: None,
    }
}

impl Buck2TestRunner {
    pub fn new(
        orchestrator_client: TestOrchestratorClient,
        spec_receiver: SpecReceiver,
        args: Vec<String>,
    ) -> buck2_error::Result<Self> {
        let config = Config::try_parse_from(args)
            .buck_error_context("Error parsing test runner arguments")?;
        let store = config
            .result_db
            .as_deref()
            .map(ResultStore::open)
            .transpose()?;
        Ok(Self {
            orchestrator_client,
            spec_receiver: Mutex::new(Some(spec_receiver)),
            config,
            filtered: Mutex::new(Vec::new()),
            store,
        })
    }

    pub async fn run_all_tests(&self) -> buck2_error::Result<()> {
        let receiver;
        {
            let mut maybe_receiver = self.spec_receiver.lock();
            receiver = maybe_receiver
                .take()
                .internal_error("Spec channel has already been consumed")?;
            drop(maybe_receiver);
        }
        let (run_verdict, filtered) = receiver
            .map(|spec| async move { self.run_spec(spec).await })
            // Use an arbitrarily large buffer -- execution throttling will be handled by the Buck2
            // executor, so no need to hold back on requests here.
            .buffer_unordered(10000)
            // If any individual test failed, consider the entire run to have failed.
            .try_fold(
                (RunVerdict::Pass, Vec::<FilteredCase>::new()),
                |(mut run_verdict, mut filtered), outcome: SpecOutcome| async move {
                    for status in &outcome.statuses {
                        if *status != TestStatus::PASS {
                            run_verdict = RunVerdict::Fail;
                        }
                    }
                    filtered.extend(outcome.filtered);
                    buck2_error::Ok((run_verdict, filtered))
                },
            )
            .await?;
        // Retained for the future report log; nothing consumes it yet.
        *self.filtered.lock() = filtered;

        self.orchestrator_client
            .end_of_test_results(run_verdict.exit_code())
            .await
    }

    /// Run one target: list its cases and run each selected case individually,
    /// or run the whole target once when its test type has no listing phase.
    async fn run_spec(&self, spec: ExternalRunnerSpec) -> buck2_error::Result<SpecOutcome> {
        let flag = listing_flag(&spec.test_type);
        match flag {
            Some(flag) => self.run_spec_with_listing(spec, flag).await,
            None => {
                let status = self.run_whole_target(spec).await?;
                Ok(SpecOutcome {
                    statuses: vec![status],
                    filtered: Vec::new(),
                })
            }
        }
    }

    async fn run_spec_with_listing(
        &self,
        spec: ExternalRunnerSpec,
        listing_extra_arg: &str,
    ) -> buck2_error::Result<SpecOutcome> {
        let ExternalRunnerSpec {
            target,
            test_type,
            command,
            env,
            ..
        } = spec;
        let target_name = format!("{}//{}:{}", target.cell, target.package, target.target);
        let target_label = target.target.clone();
        let target_handle = target.handle.clone();

        let base_command = self.base_command(command);
        let base_env = self.base_env(env)?;

        // Phase one: list cases via the `Listing` stage.
        let mut listing_command = base_command.clone();
        listing_command.push(verbatim_arg(listing_extra_arg));
        let listing_response = self
            .execute_with(
                target_handle.clone(),
                TestStage::Listing {
                    suite: target_label.clone(),
                    cacheable: true,
                },
                listing_command,
                base_env.clone(),
            )
            .await
            .buck_error_context("Test listing request failed")?;

        let listing_result = match listing_response {
            ExecuteResponse::Result(r) => r,
            ExecuteResponse::Cancelled(_) => {
                return Ok(SpecOutcome {
                    statuses: vec![TestStatus::OMITTED],
                    filtered: Vec::new(),
                });
            }
        };
        if !listing_succeeded(&listing_result) {
            // Attribute listing failures to the whole target, as before.
            let test_result = get_test_result(target_name, target_handle, listing_result);
            let status = test_result.status.clone();
            self.report_test_result(test_result)
                .await
                .buck_error_context("Test result reporting failed")?;
            return Ok(SpecOutcome {
                statuses: vec![status],
                filtered: Vec::new(),
            });
        }

        let discovered = parse_listing_output(&test_type, &execution_stdout(&listing_result));

        if discovered.is_empty() {
            // The binary reported no cases (or does not support listing): fall
            // back to a single whole-target execution.
            let status = self
                .run_single_execution(
                    target_name,
                    target_handle,
                    TestStage::Testing {
                        suite: target_label,
                        testcases: Vec::new(),
                        variant: None,
                        repeat_count: None,
                    },
                    base_command,
                    base_env,
                )
                .await?;
            return Ok(SpecOutcome {
                statuses: vec![status],
                filtered: Vec::new(),
            });
        }

        // Selection: partition into cases to run vs. filtered (with reasons).
        let mut to_run = Vec::new();
        let mut filtered = Vec::new();
        for case in &discovered {
            let last_status = self.last_recorded_status(&case.name)?;
            match select_case(&case.name, last_status.as_deref()) {
                CaseSelection::Run => to_run.push(case.clone()),
                CaseSelection::Filtered { reason } => filtered.push(FilteredCase {
                    name: case.name.clone(),
                    reason,
                }),
            }
        }

        // Report everything discovered, grouped by suite.
        let mut by_suite: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        for case in &discovered {
            by_suite
                .entry(case.suite.as_str())
                .or_default()
                .push(case.name.clone());
        }
        for (suite, names) in &by_suite {
            self.orchestrator_client
                .report_tests_discovered(target_handle.clone(), suite.to_string(), names.clone())
                .await
                .buck_error_context("Test discovery reporting failed")?;
        }

        // Phase two: run each selected case individually.
        let mut statuses = Vec::with_capacity(to_run.len());
        for case in &to_run {
            let mut command = base_command.clone();
            command.push(verbatim_arg(&run_selection_arg(&test_type, &case.name)));
            let status = self
                .run_single_execution(
                    case.name.clone(),
                    target_handle.clone(),
                    TestStage::Testing {
                        suite: case.suite.clone(),
                        testcases: vec![case.name.clone()],
                        variant: None,
                        repeat_count: None,
                    },
                    command,
                    base_env.clone(),
                )
                .await?;
            // Record the terminal status under the fully-qualified name so a
            // later run recognises it.
            if let Some(store) = &self.store {
                store.record(&case.name, &format!("{status:?}"))?;
            }
            statuses.push(status);
        }

        Ok(SpecOutcome {
            statuses,
            filtered,
        })
    }

    /// Legacy path for test types without a listing phase: one execution, one
    /// pass/fail for the whole target.
    async fn run_whole_target(&self, spec: ExternalRunnerSpec) -> buck2_error::Result<TestStatus> {
        let name = format!(
            "{}//{}:{}",
            spec.target.cell, spec.target.package, spec.target.target
        );
        let stage = TestStage::Testing {
            suite: spec.target.target.clone(),
            testcases: Vec::new(),
            variant: None,
            repeat_count: None,
        };
        let target_handle = spec.target.handle.clone();
        let command = self.base_command(spec.command);
        let env = self.base_env(spec.env)?;
        self.run_single_execution(name, target_handle, stage, command, env)
            .await
    }

    /// Execute one stage and report its result under `name`.
    async fn run_single_execution(
        &self,
        name: String,
        target_handle: ConfiguredTargetHandle,
        stage: TestStage,
        command: Vec<ArgValue>,
        env: SortedVectorMap<String, ArgValue>,
    ) -> buck2_error::Result<TestStatus> {
        let response = self
            .execute_with(target_handle.clone(), stage, command, env)
            .await
            .buck_error_context("Test execution request failed")?;

        let execution_result = match response {
            ExecuteResponse::Result(r) => r,
            ExecuteResponse::Cancelled(_) => return Ok(TestStatus::OMITTED),
        };

        let test_result = get_test_result(name, target_handle, execution_result);
        let test_status = test_result.status.clone();

        self.report_test_result(test_result)
            .await
            .buck_error_context("Test result reporting failed")?;

        Ok(test_status)
    }

    /// Last recorded status for a case, if a result database is configured.
    fn last_recorded_status(
        &self,
        case_name: &str,
    ) -> buck2_error::Result<Option<String>> {
        match &self.store {
            Some(store) => store.last_status(case_name),
            None => Ok(None),
        }
    }

    fn base_command(&self, command: Vec<ExternalRunnerSpecValue>) -> Vec<ArgValue> {
        command
            .into_iter()
            .map(|spec_value| ArgValue {
                content: ArgValueContent::ExternalRunnerSpecValue(spec_value),
                format: None,
            })
            .chain(self.config.test_arg.iter().map(|arg| ArgValue {
                content: ArgValueContent::ExternalRunnerSpecValue(
                    ExternalRunnerSpecValue::Verbatim(arg.to_owned()),
                ),
                format: None,
            }))
            .collect()
    }

    fn base_env(
        &self,
        env: impl IntoIterator<Item = (String, ExternalRunnerSpecValue)>,
    ) -> buck2_error::Result<SortedVectorMap<String, ArgValue>> {
        let config_env: Vec<_> = self
            .config
            .env
            .iter()
            .map(|s| s.parse())
            .collect::<buck2_error::Result<_>>()?;
        let config_env = config_env.iter().map(|EnvValue { name, value }| {
            (
                name.to_owned(),
                ArgValue {
                    content: ArgValueContent::ExternalRunnerSpecValue(
                        ExternalRunnerSpecValue::Verbatim(value.to_owned()),
                    ),
                    format: None,
                },
            )
        });

        Ok(env
            .into_iter()
            .map(|(key, value)| {
                (
                    key,
                    ArgValue {
                        content: ArgValueContent::ExternalRunnerSpecValue(value),
                        format: None,
                    },
                )
            })
            .chain(config_env)
            .collect())
    }

    async fn execute_with(
        &self,
        target_handle: ConfiguredTargetHandle,
        stage: TestStage,
        command: Vec<ArgValue>,
        env: SortedVectorMap<String, ArgValue>,
    ) -> buck2_error::Result<ExecuteResponse> {
        let host_sharing_requirements = HostSharingRequirements::default();
        let pre_create_dirs = Vec::new();
        let executor_override = None;

        self.orchestrator_client
            .execute2(
                stage,
                target_handle,
                command,
                env,
                Duration::from_secs(self.config.timeout),
                host_sharing_requirements,
                pre_create_dirs,
                executor_override,
                RequiredLocalResources { resources: vec![] },
                false,
            )
            .await
    }

    async fn report_test_result(&self, test_result: TestResult) -> buck2_error::Result<()> {
        self.orchestrator_client
            .report_test_result(test_result)
            .await
    }
}

fn get_test_result(
    name: String,
    target: ConfiguredTargetHandle,
    execution_result: ExecutionResult2,
) -> TestResult {
    let status = match execution_result.status {
        ExecutionStatus::Finished { exitcode } => match exitcode {
            0 => TestStatus::PASS,
            _ => TestStatus::FAIL,
        },
        ExecutionStatus::TimedOut { .. } => TestStatus::TIMEOUT,
    };
    TestResult {
        target,
        name,
        status,
        msg: None,
        duration: Some(execution_result.execution_time),
        details: format!(
            "---- STDOUT ----\n{:?}\n---- STDERR ----\n{:?}\n",
            execution_result.stdout, execution_result.stderr
        ),
        max_memory_used_bytes: execution_result.max_memory_used_bytes,
    }
}

#[derive(Debug)]
enum RunVerdict {
    Pass,
    Fail,
}

impl RunVerdict {
    fn exit_code(&self) -> i32 {
        match self {
            RunVerdict::Pass => 0,
            RunVerdict::Fail => 32,
        }
    }
}
