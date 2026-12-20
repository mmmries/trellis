//! Assertions on the shape of an executed plan (`explain (analyze, costs
//! off, timing off, summary off)`'s text).

/// Each executed node's `(rows, loops)`, with its line.
fn executed(explained: &str) -> Vec<(f64, f64, &str)> {
    let number = |line: &str, label: &str| -> Option<f64> {
        let at = line.find(label)? + label.len();
        let digits: String = line[at..]
            .chars()
            .take_while(|c| c.is_ascii_digit() || *c == '.')
            .collect();
        digits.parse().ok()
    };
    explained
        .lines()
        .filter_map(|line| Some((number(line, "rows=")?, number(line, "loops=")?, line)))
        .collect()
}

/// Asserts a page of `limit` keys read no more than a few pages' worth of
/// rows at any node, and ran no node more than `limit` times: its cost is
/// bounded by the page, not by the rows past its cursor.
pub fn assert_page_bounded(explained: &str, limit: i64) {
    let limit = limit as f64;
    let nodes = executed(explained);
    assert!(!nodes.is_empty(), "no executed node in\n{explained}");
    for (rows, loops, line) in nodes {
        assert!(
            loops <= limit,
            "a node runs {loops} times, past the page's {limit}: {line}\n{explained}"
        );
        assert!(
            rows * loops <= 4.0 * limit,
            "a node reads {} rows, past a few pages of {limit}: {line}\n{explained}",
            rows * loops
        );
    }
}

/// Asserts every executed scan of `cte` ran once: its rows are read in one
/// pass (a hash, say), not once per row of another input.
pub fn assert_read_once(explained: &str, cte: &str) {
    let scans: Vec<(f64, f64, &str)> = executed(explained)
        .into_iter()
        .filter(|(_, _, line)| line.contains(&format!("CTE Scan on {cte} ")))
        .collect();
    assert!(!scans.is_empty(), "no scan of {cte} in\n{explained}");
    for (rows, loops, line) in scans {
        assert!(
            loops <= 1.0 || rows == 0.0,
            "{cte} is read {loops} times: {line}\n{explained}"
        );
    }
}

/// Asserts every ring slot table (`seg_N`) the plan reads is read through its
/// `row_txid` index and never by a sequential scan, whether as an Index Scan
/// or as a Bitmap Heap Scan fed by Bitmap Index Scans (the exact window form
/// `row_txid >= xmax or row_txid in (xip)` plans as a BitmapOr). Returns the
/// rows each slot's scan returned, counted once per slot at the node that
/// fetches the rows (not at the bitmap index nodes beneath it).
pub fn slot_reads_by_row_txid_index(plan: &str) -> std::collections::BTreeMap<String, u64> {
    let mut rows = std::collections::BTreeMap::<String, u64>::new();
    let mut indexed = std::collections::BTreeSet::<String>::new();
    for line in plan.lines().filter(|l| l.contains(" on seg_")) {
        let table = line
            .split(" on ")
            .nth(1)
            .and_then(|t| t.split_whitespace().next())
            .expect("a table")
            .to_string();
        assert!(
            !line.contains("Seq Scan"),
            "{table} is seq-scanned: {line}\n{plan}"
        );
        if line.contains("Bitmap Index Scan") {
            let slot = table
                .strip_suffix("_row_txid_idx")
                .unwrap_or_else(|| panic!("{table} is read through another index: {line}\n{plan}"));
            indexed.insert(slot.to_string());
            continue;
        }
        if line.contains(&format!("using {table}_row_txid_idx on {table}")) {
            indexed.insert(table.clone());
        } else {
            assert!(
                line.contains("Bitmap Heap Scan"),
                "{table} is not read through its row_txid index: {line}\n{plan}"
            );
        }
        // Postgres 18 prints `rows=` with two decimals, earlier versions as
        // an integer; a node that never ran has none.
        let n = line
            .split("rows=")
            .nth(1)
            .and_then(|r| r.split([' ', ')']).next())
            .and_then(|r| r.parse::<f64>().ok())
            .unwrap_or(0.0);
        *rows.entry(table).or_default() += n.round() as u64;
    }
    for table in rows.keys() {
        assert!(
            indexed.contains(table),
            "{table} is not read through its row_txid index:\n{plan}"
        );
    }
    rows
}
