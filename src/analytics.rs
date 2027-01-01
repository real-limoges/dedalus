//! PageRank, label-propagation communities and degree over the `LINKS_TO` edges.
//! `SEE_ALSO` edges are left out, since they repeat links and would weight them twice.

use crate::atomic_file::write_atomically;
use crate::config;
use crate::csv_util::{self, CsvType};
use crate::models::EdgeType;
use anyhow::{Context, Result, bail};
use rayon::prelude::*;
use std::path::Path;
use std::time::Instant;
use tracing::{info, warn};

pub const ANALYTICS_FILE: &str = "analytics.csv";

/// `community` is the page id of one member, so it is stable across runs.
pub const ANALYTICS_HEADER: [&str; 4] =
    ["id:ID", "pagerank:double", "community:long", "degree:int"];

#[derive(Debug, Clone)]
pub struct AnalyticsConfig {
    pub output_dir: String,
    pub pagerank_iterations: u32,
    pub pagerank_damping: f64,
    pub pagerank_epsilon: f64,
    pub label_propagation_max_iterations: u32,
}

impl Default for AnalyticsConfig {
    fn default() -> Self {
        Self {
            output_dir: String::new(),
            pagerank_iterations: config::PAGERANK_ITERATIONS,
            pagerank_damping: config::PAGERANK_DAMPING,
            pagerank_epsilon: config::PAGERANK_EPSILON,
            label_propagation_max_iterations: config::LABEL_PROPAGATION_MAX_ITERATIONS,
        }
    }
}

pub fn parse_damping(text: &str) -> Result<f64, String> {
    let value = text
        .parse::<f64>()
        .map_err(|_| "damping factor must be a number".to_string())?;
    if value > 0.0 && value < 1.0 {
        Ok(value)
    } else {
        Err("damping factor must be greater than 0 and less than 1".to_string())
    }
}

#[derive(Debug, Default)]
pub struct AnalyticsStats {
    pub node_count: usize,
    pub edge_count: usize,
    /// `LINKS_TO` rows whose source or target is not in `nodes.csv`.
    pub skipped_edges: u64,
    pub duplicate_nodes: u64,
    pub pagerank_iterations_run: u32,
    /// Total rank that moved in the last PageRank iteration.
    pub pagerank_residual: f64,
    pub communities_found: usize,
    pub elapsed_secs: f64,
}

/// Compressed Sparse Row graph, with both directions stored.
struct CsrGraph {
    n: usize,
    /// `row_ptr[i]..row_ptr[i + 1]` is node i's range in `col_idx`.
    row_ptr: Vec<usize>,
    col_idx: Vec<u32>,
    in_row_ptr: Vec<usize>,
    in_col_idx: Vec<u32>,
    dense_to_wiki: Vec<u32>,
}

impl CsrGraph {
    fn out_neighbors(&self, i: usize) -> &[u32] {
        &self.col_idx[self.row_ptr[i]..self.row_ptr[i + 1]]
    }

    fn in_neighbors(&self, i: usize) -> &[u32] {
        &self.in_col_idx[self.in_row_ptr[i]..self.in_row_ptr[i + 1]]
    }
}

struct GraphBuild {
    graph: CsrGraph,
    duplicate_nodes: u64,
    skipped_edges: u64,
}

pub fn run_analytics(config: &AnalyticsConfig) -> Result<AnalyticsStats> {
    let start = Instant::now();
    let output_dir = &config.output_dir;

    csv_util::require_csvs(output_dir)?;

    let GraphBuild {
        graph,
        duplicate_nodes,
        skipped_edges,
    } = build_graph(output_dir)?;
    if graph.n == 0 {
        bail!("nodes.csv in {output_dir} has no articles");
    }
    info!(
        nodes = graph.n,
        edges = graph.col_idx.len(),
        skipped_edges,
        duplicate_nodes,
        "Graph built from CSVs"
    );

    let pagerank = compute_pagerank(
        &graph,
        config.pagerank_damping,
        config.pagerank_iterations,
        config.pagerank_epsilon,
    );
    let communities = compute_label_propagation(&graph, config.label_propagation_max_iterations);
    let communities_found = communities
        .iter()
        .copied()
        .collect::<rustc_hash::FxHashSet<u32>>()
        .len();
    info!(
        communities = communities_found,
        "Community detection complete"
    );
    let degrees = compute_degrees(&graph);

    write_analytics(output_dir, &graph, &pagerank.ranks, &communities, &degrees)?;

    Ok(AnalyticsStats {
        node_count: graph.n,
        edge_count: graph.col_idx.len(),
        skipped_edges,
        duplicate_nodes,
        pagerank_iterations_run: pagerank.iterations,
        pagerank_residual: pagerank.residual,
        communities_found,
        elapsed_secs: start.elapsed().as_secs_f64(),
    })
}

// Building the graph

/// Reads edges twice (count, then fill) so no per-node `Vec` is ever held.
fn build_graph(output_dir: &str) -> Result<GraphBuild> {
    let nodes_path = Path::new(output_dir).join(CsvType::Nodes.file_name());
    let edges_path = Path::new(output_dir).join(CsvType::Edges.file_name());

    let (dense_to_wiki, id_map, duplicate_nodes) = read_node_ids(&nodes_path)?;
    if duplicate_nodes > 0 {
        warn!(
            duplicate_nodes,
            "nodes.csv repeats ids; kept the first of each"
        );
    }
    let n = dense_to_wiki.len();

    let mut out_degree = vec![0u32; n];
    let mut in_degree = vec![0u32; n];
    let skipped_edges = for_each_link(&edges_path, &id_map, |src, dst| {
        out_degree[src as usize] += 1;
        in_degree[dst as usize] += 1;
    })?;

    let row_ptr = prefix_sums(&out_degree);
    let in_row_ptr = prefix_sums(&in_degree);
    let mut col_idx = vec![0u32; row_ptr[n]];
    let mut in_col_idx = vec![0u32; in_row_ptr[n]];
    let mut out_next = row_ptr[..n].to_vec();
    let mut in_next = in_row_ptr[..n].to_vec();
    for_each_link(&edges_path, &id_map, |src, dst| {
        let (src, dst) = (src as usize, dst as usize);
        col_idx[out_next[src]] = dst as u32;
        out_next[src] += 1;
        in_col_idx[in_next[dst]] = src as u32;
        in_next[dst] += 1;
    })?;

    Ok(GraphBuild {
        graph: CsrGraph {
            n,
            row_ptr,
            col_idx,
            in_row_ptr,
            in_col_idx,
            dense_to_wiki,
        },
        duplicate_nodes,
        skipped_edges,
    })
}

/// Wiki page id to dense node index, as a `Vec` indexed by wiki id.
/// Page ids are dense enough (about 80M for 7M articles) that this beats hashing.
struct DenseIds {
    dense_by_wiki: Vec<u32>,
}

impl DenseIds {
    const ABSENT: u32 = u32::MAX;

    fn new() -> Self {
        Self {
            dense_by_wiki: Vec::new(),
        }
    }

    /// Returns `false`, changing nothing, if `wiki_id` already has a node.
    fn insert(&mut self, wiki_id: u32, dense: u32) -> bool {
        let slot = wiki_id as usize;
        if slot >= self.dense_by_wiki.len() {
            self.dense_by_wiki.resize(slot + 1, Self::ABSENT);
        }
        if self.dense_by_wiki[slot] != Self::ABSENT {
            return false;
        }
        self.dense_by_wiki[slot] = dense;
        true
    }

    fn get(&self, wiki_id: u32) -> Option<u32> {
        self.dense_by_wiki
            .get(wiki_id as usize)
            .copied()
            .filter(|&dense| dense != Self::ABSENT)
    }
}

fn open_csv(path: &Path) -> Result<csv::Reader<std::fs::File>> {
    csv::ReaderBuilder::new()
        .buffer_capacity(config::CSV_READER_BUF_SIZE)
        .from_path(path)
        .with_context(|| format!("Failed to open {}", path.display()))
}

/// Returns the dense-to-wiki list, the wiki-to-dense map, and the count of repeated ids.
fn read_node_ids(path: &Path) -> Result<(Vec<u32>, DenseIds, u64)> {
    let mut reader = open_csv(path)?;
    let mut record = csv::ByteRecord::new();
    let mut dense_to_wiki = Vec::new();
    let mut id_map = DenseIds::new();
    let mut duplicates = 0u64;
    while reader
        .read_byte_record(&mut record)
        .with_context(|| format!("Failed to read {}", path.display()))?
    {
        let wiki_id = parse_id(&record, 0, "node id")?;
        let dense = u32::try_from(dense_to_wiki.len())
            .ok()
            .filter(|&d| d != DenseIds::ABSENT)
            .context("nodes.csv has too many articles for u32 node indices")?;
        if id_map.insert(wiki_id, dense) {
            dense_to_wiki.push(wiki_id);
        } else {
            duplicates += 1;
        }
    }
    Ok((dense_to_wiki, id_map, duplicates))
}

/// Returns how many `LINKS_TO` rows were skipped for an unknown endpoint.
fn for_each_link(path: &Path, id_map: &DenseIds, mut visit: impl FnMut(u32, u32)) -> Result<u64> {
    let links_to = EdgeType::LinksTo.as_str().as_bytes();
    let mut reader = open_csv(path)?;
    let mut record = csv::ByteRecord::new();
    let mut skipped = 0u64;
    while reader
        .read_byte_record(&mut record)
        .with_context(|| format!("Failed to read {}", path.display()))?
    {
        let edge_type = record.get(2).context("Edge row without a :TYPE")?;
        if edge_type != links_to {
            continue;
        }
        let src = parse_id(&record, 0, "edge source")?;
        let dst = parse_id(&record, 1, "edge target")?;
        match (id_map.get(src), id_map.get(dst)) {
            (Some(s), Some(d)) => visit(s, d),
            _ => skipped += 1,
        }
    }
    Ok(skipped)
}

fn parse_id(record: &csv::ByteRecord, column: usize, what: &str) -> Result<u32> {
    let field = record
        .get(column)
        .with_context(|| format!("Row without a {what}: {record:?}"))?;
    std::str::from_utf8(field)
        .ok()
        .and_then(|s| s.parse().ok())
        .with_context(|| format!("Invalid {what} {:?}", String::from_utf8_lossy(field)))
}

/// `[0, d0, d0 + d1, ...]`
fn prefix_sums(degrees: &[u32]) -> Vec<usize> {
    std::iter::once(0)
        .chain(degrees.iter().scan(0usize, |total, &d| {
            *total += d as usize;
            Some(*total)
        }))
        .collect()
}

// PageRank

struct PageRank {
    ranks: Vec<f64>,
    iterations: u32,
    residual: f64,
}

/// A dangling node's rank is spread evenly over all nodes, so the ranks always sum to 1.
fn compute_pagerank(graph: &CsrGraph, damping: f64, max_iterations: u32, epsilon: f64) -> PageRank {
    let n = graph.n;
    if n == 0 {
        return PageRank {
            ranks: vec![],
            iterations: 0,
            residual: 0.0,
        };
    }

    let out_degree: Vec<usize> = (0..n).map(|i| graph.out_neighbors(i).len()).collect();
    let mut rank = vec![1.0 / n as f64; n];
    let mut new_rank = vec![0.0f64; n];
    // What each node sends along each link; a dangling node's goes through `dangling_mass`.
    let mut contrib = vec![0.0f64; n];
    let mut iterations = 0u32;
    let mut residual = f64::INFINITY;

    while iterations < max_iterations && residual >= epsilon {
        let dangling_mass: f64 = (0..n)
            .into_par_iter()
            .filter(|&i| out_degree[i] == 0)
            .map(|i| rank[i])
            .sum();
        let base = (1.0 - damping) / n as f64 + damping * dangling_mass / n as f64;

        contrib.par_iter_mut().enumerate().for_each(|(i, c)| {
            *c = match out_degree[i] {
                0 => 0.0,
                d => rank[i] / d as f64,
            };
        });
        new_rank.par_iter_mut().enumerate().for_each(|(i, r)| {
            let inflow: f64 = graph
                .in_neighbors(i)
                .iter()
                .map(|&src| contrib[src as usize])
                .sum();
            *r = base + damping * inflow;
        });

        residual = rank
            .par_iter()
            .zip(new_rank.par_iter())
            .map(|(a, b)| (a - b).abs())
            .sum();
        std::mem::swap(&mut rank, &mut new_rank);
        iterations += 1;
    }

    info!(iterations, residual, "PageRank finished");
    PageRank {
        ranks: rank,
        iterations,
        residual,
    }
}

// Communities and degree

/// Synchronous: each pass reads only the previous pass's labels.
/// The self vote stops two linked nodes from swapping labels forever.
/// Ties go to the smallest label, so the result does not depend on thread timing.
fn compute_label_propagation(graph: &CsrGraph, max_iterations: u32) -> Vec<u32> {
    let mut labels: Vec<u32> = (0..graph.n as u32).collect();
    let mut next: Vec<u32> = vec![0; graph.n];

    for iteration in 1..=max_iterations {
        next.par_iter_mut()
            .enumerate()
            .for_each_init(Vec::new, |votes, (i, label)| {
                *label = most_common_label(graph, &labels, i, votes);
            });
        let changed = labels
            .par_iter()
            .zip(next.par_iter())
            .filter(|(old, new)| old != new)
            .count();
        std::mem::swap(&mut labels, &mut next);
        info!(iteration, changed, "Label propagation pass");
        if changed == 0 {
            info!(iteration, "Label propagation converged");
            break;
        }
    }
    labels
}

/// Sorted votes counted in runs, cheaper than a hash map per node.
/// Only a strictly larger count replaces the best, so a tie keeps the smaller label.
fn most_common_label(graph: &CsrGraph, labels: &[u32], i: usize, votes: &mut Vec<u32>) -> u32 {
    votes.clear();
    votes.push(labels[i]);
    let neighbors = graph.out_neighbors(i).iter().chain(graph.in_neighbors(i));
    votes.extend(neighbors.map(|&neighbor| labels[neighbor as usize]));
    votes.sort_unstable();

    let mut best = (votes[0], 0usize);
    for run in votes.chunk_by(|a, b| a == b) {
        if run.len() > best.1 {
            best = (run[0], run.len());
        }
    }
    best.0
}

fn compute_degrees(graph: &CsrGraph) -> Vec<u32> {
    (0..graph.n)
        .map(|i| (graph.out_neighbors(i).len() + graph.in_neighbors(i).len()) as u32)
        .collect()
}

// Output

fn write_analytics(
    output_dir: &str,
    graph: &CsrGraph,
    pagerank: &[f64],
    communities: &[u32],
    degrees: &[u32],
) -> Result<()> {
    let path = Path::new(output_dir).join(ANALYTICS_FILE);
    write_atomically(&path, |out| {
        let mut writer = csv::WriterBuilder::new()
            .has_headers(false)
            .from_writer(out);
        writer.write_record(ANALYTICS_HEADER)?;
        for i in 0..graph.n {
            let community = graph.dense_to_wiki[communities[i] as usize];
            writer.serialize((graph.dense_to_wiki[i], pagerank[i], community, degrees[i]))?;
        }
        writer.flush()?;
        Ok(())
    })
    .with_context(|| format!("Failed to write {}", path.display()))?;
    info!(rows = graph.n, path = %path.display(), "Analytics written");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustc_hash::FxHashMap;
    use tempfile::TempDir;

    fn write_graph(dir: &Path, nodes: &[u32], edges: &[(u32, u32, &str)]) {
        let node_rows: String = nodes
            .iter()
            .map(|id| format!("{id},Title {id},Page\n"))
            .collect();
        std::fs::write(
            dir.join("nodes.csv"),
            format!("id:ID,title,:LABEL\n{node_rows}"),
        )
        .unwrap();
        let edge_rows: String = edges
            .iter()
            .map(|(s, d, t)| format!("{s},{d},{t}\n"))
            .collect();
        std::fs::write(
            dir.join("edges.csv"),
            format!(":START_ID,:END_ID,:TYPE\n{edge_rows}"),
        )
        .unwrap();
    }

    /// A -> B, A -> C, B -> C, C -> D; D is dangling.
    fn write_chain(dir: &Path) {
        write_graph(
            dir,
            &[10, 20, 30, 40],
            &[
                (10, 20, "LINKS_TO"),
                (10, 30, "LINKS_TO"),
                (20, 30, "LINKS_TO"),
                (30, 40, "LINKS_TO"),
            ],
        );
    }

    fn graph_of(dir: &TempDir) -> GraphBuild {
        build_graph(dir.path().to_str().unwrap()).unwrap()
    }

    #[test]
    fn build_graph_fills_both_directions() {
        let dir = TempDir::new().unwrap();
        write_chain(dir.path());
        let graph = graph_of(&dir).graph;
        assert_eq!(graph.n, 4);
        assert_eq!(graph.out_neighbors(0), &[1, 2]);
        assert_eq!(graph.out_neighbors(3), &[] as &[u32]);
        assert_eq!(graph.in_neighbors(2), &[0, 1]);
    }

    #[test]
    fn build_graph_uses_links_to_only_and_skips_unknown_endpoints() {
        let dir = TempDir::new().unwrap();
        write_graph(
            dir.path(),
            &[1, 2],
            &[(1, 2, "LINKS_TO"), (2, 1, "SEE_ALSO"), (1, 99, "LINKS_TO")],
        );
        let built = graph_of(&dir);
        assert_eq!(built.graph.col_idx, vec![1]);
        assert_eq!(built.skipped_edges, 1);
    }

    #[test]
    fn build_graph_keeps_the_first_of_a_repeated_node() {
        let dir = TempDir::new().unwrap();
        write_graph(dir.path(), &[1, 2, 1], &[(1, 2, "LINKS_TO")]);
        let built = graph_of(&dir);
        assert_eq!(built.graph.dense_to_wiki, vec![1, 2]);
        assert_eq!(built.duplicate_nodes, 1);
    }

    #[test]
    fn build_graph_rejects_a_row_without_a_type() {
        let dir = TempDir::new().unwrap();
        write_graph(dir.path(), &[1, 2], &[]);
        std::fs::write(dir.path().join("edges.csv"), ":START_ID,:END_ID\n1,2\n").unwrap();
        assert!(build_graph(dir.path().to_str().unwrap()).is_err());
    }

    #[test]
    fn pagerank_sums_to_one_with_a_dangling_node() {
        let dir = TempDir::new().unwrap();
        write_chain(dir.path());
        let pr = compute_pagerank(&graph_of(&dir).graph, 0.85, 100, 1e-12);
        let total: f64 = pr.ranks.iter().sum();
        assert!((total - 1.0).abs() < 1e-9, "ranks sum to {total}");
        assert!(pr.residual < 1e-12);
        assert!(
            pr.ranks[3] > pr.ranks[0],
            "D receives rank, A receives none"
        );
    }

    #[test]
    fn pagerank_of_an_empty_graph_is_empty() {
        let graph = CsrGraph {
            n: 0,
            row_ptr: vec![0],
            col_idx: vec![],
            in_row_ptr: vec![0],
            in_col_idx: vec![],
            dense_to_wiki: vec![],
        };
        let pr = compute_pagerank(&graph, 0.85, 100, 1e-6);
        assert!(pr.ranks.is_empty());
        assert_eq!(pr.iterations, 0);
    }

    #[test]
    fn degrees_count_both_directions() {
        let dir = TempDir::new().unwrap();
        write_chain(dir.path());
        assert_eq!(compute_degrees(&graph_of(&dir).graph), vec![2, 2, 3, 1]);
    }

    #[test]
    fn label_propagation_separates_two_triangles() {
        let dir = TempDir::new().unwrap();
        write_graph(
            dir.path(),
            &[1, 2, 3, 4, 5, 6],
            &[
                (1, 2, "LINKS_TO"),
                (2, 3, "LINKS_TO"),
                (3, 1, "LINKS_TO"),
                (4, 5, "LINKS_TO"),
                (5, 6, "LINKS_TO"),
                (6, 4, "LINKS_TO"),
            ],
        );
        let labels = compute_label_propagation(&graph_of(&dir).graph, 50);
        assert!(labels[0] == labels[1] && labels[1] == labels[2]);
        assert!(labels[3] == labels[4] && labels[4] == labels[5]);
        assert_ne!(labels[0], labels[3]);
    }

    /// The hash-map reference that `most_common_label` must agree with.
    fn reference_label(graph: &CsrGraph, labels: &[u32], i: usize) -> u32 {
        let mut counts: FxHashMap<u32, u32> = FxHashMap::default();
        counts.insert(labels[i], 1);
        for &neighbor in graph.out_neighbors(i).iter().chain(graph.in_neighbors(i)) {
            *counts.entry(labels[neighbor as usize]).or_insert(0) += 1;
        }
        counts
            .iter()
            .max_by(|(label_a, count_a), (label_b, count_b)| {
                count_a.cmp(count_b).then(label_b.cmp(label_a))
            })
            .map_or(labels[i], |(&label, _)| label)
    }

    #[test]
    fn most_common_label_agrees_with_the_hash_map_count() {
        // Node 0 links to every other node, so its vote is over all labels.
        let dir = TempDir::new().unwrap();
        let nodes: Vec<u32> = (1..=9).collect();
        let edges: Vec<(u32, u32, &str)> = (2..=9).map(|d| (1, d, "LINKS_TO")).collect();
        write_graph(dir.path(), &nodes, &edges);
        let graph = graph_of(&dir).graph;

        let label_sets: [&[u32]; 4] = [
            &[0, 1, 2, 3, 4, 5, 6, 7, 8], // all distinct: the smallest label wins
            &[8, 3, 3, 5, 5, 1, 1, 7, 7], // a three-way tie at two votes
            &[4, 4, 4, 2, 2, 2, 9, 9, 9], // own label in a tie
            &[6, 6, 6, 6, 0, 0, 0, 0, 0], // a clear winner
        ];
        let mut votes = Vec::new();
        for labels in label_sets {
            for i in 0..graph.n {
                assert_eq!(
                    most_common_label(&graph, labels, i, &mut votes),
                    reference_label(&graph, labels, i),
                    "labels {labels:?}, node {i}"
                );
            }
        }
    }

    #[test]
    fn pagerank_matches_the_per_link_division_bit_for_bit() {
        let dir = TempDir::new().unwrap();
        write_chain(dir.path());
        let graph = graph_of(&dir).graph;
        let (n, damping) = (graph.n, 0.85);

        let out_degree: Vec<usize> = (0..n).map(|i| graph.out_neighbors(i).len()).collect();
        let mut rank = vec![1.0 / n as f64; n];
        for _ in 0..20 {
            let dangling: f64 = (0..n)
                .filter(|&i| out_degree[i] == 0)
                .map(|i| rank[i])
                .sum();
            let base = (1.0 - damping) / n as f64 + damping * dangling / n as f64;
            rank = (0..n)
                .map(|i| {
                    let inflow: f64 = graph
                        .in_neighbors(i)
                        .iter()
                        .map(|&s| rank[s as usize] / out_degree[s as usize] as f64)
                        .sum();
                    base + damping * inflow
                })
                .collect();
        }

        let pr = compute_pagerank(&graph, damping, 20, 0.0);
        assert_eq!(pr.ranks, rank);
    }

    #[test]
    fn label_propagation_settles_a_linked_pair() {
        let dir = TempDir::new().unwrap();
        write_graph(dir.path(), &[1, 2], &[(1, 2, "LINKS_TO")]);
        let labels = compute_label_propagation(&graph_of(&dir).graph, 50);
        assert_eq!(labels, vec![0, 0]);
    }

    #[test]
    fn run_analytics_writes_one_row_per_article() {
        let dir = TempDir::new().unwrap();
        write_chain(dir.path());
        let config = AnalyticsConfig {
            output_dir: dir.path().to_str().unwrap().to_string(),
            ..Default::default()
        };

        let stats = run_analytics(&config).unwrap();

        assert_eq!(stats.node_count, 4);
        assert_eq!(stats.edge_count, 4);
        let content = std::fs::read_to_string(dir.path().join(ANALYTICS_FILE)).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines[0], "id:ID,pagerank:double,community:long,degree:int");
        assert_eq!(lines.len(), 5);
        assert!(lines[1].starts_with("10,") && lines[1].ends_with(",2"));
    }

    #[test]
    fn run_analytics_fails_on_an_empty_graph() {
        let dir = TempDir::new().unwrap();
        write_graph(dir.path(), &[], &[]);
        let config = AnalyticsConfig {
            output_dir: dir.path().to_str().unwrap().to_string(),
            ..Default::default()
        };
        let err = run_analytics(&config).unwrap_err();
        assert!(err.to_string().contains("no articles"));
    }

    #[test]
    fn run_analytics_requires_nodes_csv() {
        let dir = TempDir::new().unwrap();
        let config = AnalyticsConfig {
            output_dir: dir.path().to_str().unwrap().to_string(),
            ..Default::default()
        };
        let err = run_analytics(&config).unwrap_err();
        assert!(err.to_string().contains("nodes.csv found"));
    }

    #[test]
    fn parse_damping_requires_a_value_strictly_between_zero_and_one() {
        assert!(parse_damping("0.85").is_ok());
        for bad in ["0", "1", "-0.1", "1.5", "x", "NaN", "inf"] {
            assert!(parse_damping(bad).is_err(), "{bad} should be rejected");
        }
    }
}
