use assert_cmd::Command;

#[test]
fn help_lists_storage_flag() {
    let mut cmd = Command::cargo_bin("fsimage-merge").unwrap();
    cmd.arg("--help");
    cmd.assert()
        .success()
        .stdout(predicates::str::contains("--storage"));
}
