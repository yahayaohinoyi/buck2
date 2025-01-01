/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

use std::sync::Arc;
use std::time::Duration;

use buck2_common::sqlite::key_value_table::KeyValueSqliteTable;
use buck2_error::BuckErrorContext;
use buck2_error::internal_error;
use buck2_hash::StdBuckHashMap;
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
use host_sharing::HostSharingRequirements;
use parking_lot::Mutex;
use rusqlite::Connection;

use crate::config::Config;
use crate::config::EnvValue;

pub type SpecReceiver = UnboundedReceiver<ExternalRunnerSpec>;

use futures::channel::mpsc::UnboundedReceiver;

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
}

impl Buck2TestRunner {
    pub fn new(
        orchestrator_client: TestOrchestratorClient,
        spec_receiver: SpecReceiver,
        args: Vec<String>,
    ) -> buck2_error::Result<Self> {
        let config = Config::try_parse_from(args)
            .buck_error_context("Error parsing test runner arguments")?;
        Ok(Self {
            orchestrator_client,
            spec_receiver: Mutex::new(Some(spec_receiver)),
            config,
        })
    }

    pub async fn run_all_tests(&self) -> buck2_error::Result<()> {
        let mut receiver;
        {
            let mut maybe_receiver = self.spec_receiver.lock();
            receiver = maybe_receiver
                .take()
                .ok_or_else(|| internal_error!("Spec channel has already been consumed"))?;
            drop(maybe_receiver);
        }

        // Optional persisted record of each case's last status, used to skip
        // cases that already passed.
        let store = match &self.config.result_db {
            Some(path) => Some(ResultStore::open(path)?),
            None => None,
        };

        let mut run_verdict = RunVerdict::Pass;
        while let Some(spec) = receiver.next().await {
            // With a result store, run case-granularly (list, select, run-each,
            // record). Without one, preserve the original behavior: run the whole
            // test target as a single execution.
            let spec_verdict = match store.as_ref() {
                Some(store) => self
                    .discover_select_run(spec, store)
                    .await
                    .buck_error_context("Test listing/selection/execution failed")?,
                None => self
                    .run_whole_spec(spec)
                    .await
                    .buck_error_context("Test execution failed")?,
            };
            if let RunVerdict::Fail = spec_verdict {
                run_verdict = RunVerdict::Fail;
            }
        }

        self.orchestrator_client
            .end_of_test_results(run_verdict.exit_code())
            .await
    }

    /// Original behavior, used when no result store is configured: run the whole
    /// test target as a single execution, with no listing or per-case selection,
    /// and report its result. This keeps non-gtest targets and the default
    /// `buck2 test` path working exactly as before `--result-db` existed.
    async fn run_whole_spec(
        &self,
        spec: ExternalRunnerSpec,
    ) -> buck2_error::Result<RunVerdict> {
        let name = format!(
            "{}//{}:{}",
            spec.target.cell, spec.target.package, spec.target.target
        );
        let target_handle = spec.target.handle;
        let suite = spec.target.target.clone();
        let env = self.build_env(&spec)?;

        let execution_response = self
            .orchestrator_client
            .execute2(
                TestStage::Testing {
                    suite,
                    testcases: Vec::new(),
                    variant: None,
                    repeat_count: None,
                },
                target_handle,
                build_command(&spec.command, self.config.test_arg.iter().cloned()),
                env,
                Duration::from_secs(self.config.timeout),
                HostSharingRequirements::default(),
                Vec::new(),
                None,
                RequiredLocalResources { resources: vec![] },
                false,
            )
            .await
            .buck_error_context("Test execution request failed")?;

        let execution_result = match execution_response {
            ExecuteResponse::Result(r) => r,
            ExecuteResponse::Cancelled(_) => return Ok(RunVerdict::Pass),
        };

        let test_result = get_test_result(name, target_handle, execution_result);
        let status = test_result.status.clone();
        self.report_test_result(test_result)
            .await
            .buck_error_context("Test result reporting failed")?;

        Ok(if status == TestStatus::PASS {
            RunVerdict::Pass
        } else {
            RunVerdict::Fail
        })
    }

    /// List a spec's individual test cases, report them, then run only the cases
    /// that should run on this invocation (skipping disabled cases and cases that
    /// previously passed), recording each result.
    async fn discover_select_run(
        &self,
        spec: ExternalRunnerSpec,
        store: &ResultStore,
    ) -> buck2_error::Result<RunVerdict> {
        let suite = spec.target.target.clone();
        let target_handle = spec.target.handle;
        let base_command = spec.command.clone();
        let env = self.build_env(&spec)?;

        // 1. List the individual test cases.
        let listing_response = self
            .orchestrator_client
            .execute2(
                TestStage::Listing {
                    suite: suite.clone(),
                    cacheable: true,
                },
                target_handle,
                build_command(&base_command, ["--gtest_list_tests".to_owned()]),
                env.clone(),
                Duration::from_secs(self.config.timeout),
                HostSharingRequirements::default(),
                Vec::new(),
                None,
                RequiredLocalResources { resources: vec![] },
                false,
            )
            .await
            .buck_error_context("Listing execution request failed")?;

        let listing_result = match listing_response {
            ExecuteResponse::Result(r) => r,
            ExecuteResponse::Cancelled(_) => return Ok(RunVerdict::Pass),
        };
        let listing_output = match listing_result.stdout {
            ExecutionStream::Inline(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        };
        let discovered = parse_gtest_listing(&listing_output);

        // 2. Report the discovered test cases.
        self.orchestrator_client
            .report_tests_discovered(target_handle, suite.clone(), discovered.clone())
            .await
            .buck_error_context("Reporting discovered tests failed")?;

        // 3. Run each case that should run, recording its result.
        let mut run_verdict = RunVerdict::Pass;
        for name in &discovered {
            // Disabled cases are listed but never run.
            if is_disabled(name) {
                continue;
            }
            // Skip cases that already passed in a previous run.
            if store.last_status(name)?.as_deref() == Some("PASS") {
                continue;
            }

            let execution_response = self
                .orchestrator_client
                .execute2(
                    TestStage::Testing {
                        suite: suite.clone(),
                        testcases: vec![name.clone()],
                        variant: None,
                        repeat_count: None,
                    },
                    target_handle,
                    build_command(&base_command, [format!("--gtest_filter={name}")]),
                    env.clone(),
                    Duration::from_secs(self.config.timeout),
                    HostSharingRequirements::default(),
                    Vec::new(),
                    None,
                    RequiredLocalResources { resources: vec![] },
                    false,
                )
                .await
                .buck_error_context("Test execution request failed")?;

            let execution_result = match execution_response {
                ExecuteResponse::Result(r) => r,
                ExecuteResponse::Cancelled(_) => continue,
            };

            let test_result = get_test_result(name.clone(), target_handle, execution_result);
            let status = test_result.status.clone();
            store.record(name.split(".").last().unwrap_or(name), &format!("{status:?}"))?;
            if status != TestStatus::PASS {
                run_verdict = RunVerdict::Fail;
            }
            self.report_test_result(test_result)
                .await
                .buck_error_context("Test result reporting failed")?;
        }

        Ok(run_verdict)
    }

    fn build_env(
        &self,
        spec: &ExternalRunnerSpec,
    ) -> buck2_error::Result<sorted_vector_map::SortedVectorMap<String, ArgValue>> {
        let config_env: Vec<EnvValue> = self
            .config
            .env
            .iter()
            .map(|s| s.parse())
            .collect::<buck2_error::Result<_>>()?;
        let env = spec
            .env
            .iter()
            .map(|(key, value)| {
                (
                    key.to_owned(),
                    ArgValue {
                        content: ArgValueContent::ExternalRunnerSpecValue(value.clone()),
                        format: None,
                    },
                )
            })
            .chain(config_env.iter().map(|EnvValue { name, value }| {
                (
                    name.to_owned(),
                    ArgValue {
                        content: ArgValueContent::ExternalRunnerSpecValue(
                            ExternalRunnerSpecValue::Verbatim(value.to_owned()),
                        ),
                        format: None,
                    },
                )
            }))
            .collect();
        Ok(env)
    }

    async fn report_test_result(&self, test_result: TestResult) -> buck2_error::Result<()> {
        self.orchestrator_client
            .report_test_result(test_result)
            .await
    }
}

/// Build an `execute2` command from a spec's base command plus extra verbatim args.
fn build_command(
    base: &[ExternalRunnerSpecValue],
    extra: impl IntoIterator<Item = String>,
) -> Vec<ArgValue> {
    base.iter()
        .cloned()
        .map(|spec_value| ArgValue {
            content: ArgValueContent::ExternalRunnerSpecValue(spec_value),
            format: None,
        })
        .chain(extra.into_iter().map(|arg| ArgValue {
            content: ArgValueContent::ExternalRunnerSpecValue(ExternalRunnerSpecValue::Verbatim(
                arg,
            )),
            format: None,
        }))
        .collect()
}

/// Parse `<binary> --gtest_list_tests`: unindented lines ending in `.` are suites;
/// the indented lines beneath are cases. A test name is `Suite.Case`. Trailing
/// `# ...` annotations (e.g. on parameterized cases) are stripped.
fn parse_gtest_listing(output: &str) -> Vec<String> {
    let mut tests = Vec::new();
    let mut current_suite: Option<String> = None;
    for line in output.lines() {
        let line = match line.split_once('#') {
            Some((before, _)) => before,
            None => line,
        };
        if line.trim().is_empty() {
            continue;
        }
        if line.starts_with(char::is_whitespace) {
            if let Some(suite) = &current_suite {
                let case = line.trim();
                if !case.is_empty() {
                    tests.push(format!("{suite}{case}"));
                }
            }
        } else {
            current_suite = Some(line.trim().to_owned());
        }
    }
    tests
}

/// A gtest case is disabled if its suite or test component is prefixed `DISABLED_`.
fn is_disabled(name: &str) -> bool {
    match name.split_once('.') {
        Some((suite, case)) => suite.starts_with("DISABLED_") || case.starts_with("DISABLED_"),
        None => name.starts_with("DISABLED_"),
    }
}

/// A SQLite-backed record of each test case's last status, built on buck2's
/// generic key/value sqlite table.
struct ResultStore {
    table: KeyValueSqliteTable,
}

impl ResultStore {
    fn open(path: &str) -> buck2_error::Result<Self> {
        let connection = Connection::open(path).map_err(buck2_error::Error::from)?;
        let table =
            KeyValueSqliteTable::new("test_results".to_owned(), Arc::new(Mutex::new(connection)));
        // Create the table if this is a fresh database; ignore "already exists".
        let _ = table.create_table();
        Ok(Self { table })
    }

    fn last_status(&self, name: &str) -> buck2_error::Result<Option<String>> {
        self.table.get(name)
    }

    fn record(&self, name: &str, status: &str) -> buck2_error::Result<()> {
        let map = StdBuckHashMap::from_iter([(name.to_owned(), status.to_owned())]);
        self.table.insert_all(map)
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
