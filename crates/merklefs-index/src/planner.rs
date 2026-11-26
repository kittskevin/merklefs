//! Sound regex-to-trigram `QueryPlan` compiler (`regex-syntax` translated HIR)
//! and parity-matched `regex::bytes::Regex` verifier builder.

use std::collections::BTreeSet;

use regex::bytes::{Regex, RegexBuilder};
use regex_syntax::hir::{Class, Hir, HirKind};
use regex_syntax::ParserBuilder;

use crate::error::IndexError;
use crate::format::{ValidatedTrigramIndex, DOC_FLAG_BINARY, DOC_FLAG_TOO_LARGE};

pub const MAX_PATTERN_BYTES: usize = 8 * 1024;
pub const MAX_REGEX_NEST_LIMIT: u32 = 64;
pub const MAX_REGEX_SIZE_LIMIT: usize = 10 * 1024 * 1024;
pub const MAX_QUERY_TRIGRAMS: usize = 64;
pub const MAX_UNION_BRANCHES: usize = 64;

#[derive(Debug, Clone)]
pub struct SearchOptions {
    pub fixed_strings: bool,
    pub ignore_case: bool,
    pub include_binary: bool,
    pub path_prefix: Option<Vec<u8>>,
    pub max_matches: usize,
    pub max_candidates: usize,
    pub max_hydrate_bytes: u64,
    pub require_index: bool,
}

impl Default for SearchOptions {
    fn default() -> Self {
        Self {
            fixed_strings: false,
            ignore_case: false,
            include_binary: false,
            path_prefix: None,
            max_matches: 10_000,
            max_candidates: 100_000,
            max_hydrate_bytes: 256 * 1024 * 1024,
            require_index: false,
        }
    }
}

/// Sound boolean trigram query plan over an ASCII-lowercased `MKTG` v1 index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryPlan {
    /// Unsatisfiable: provably matches zero documents.
    None,
    /// Must scan every document permitted by the active binary policy (including <3-byte files!).
    FullScan,
    /// Document MUST contain this ASCII-lowercased 3-byte trigram.
    Trigram([u8; 3]),
    /// Intersection (AND): document must satisfy ALL child plans.
    All(Vec<QueryPlan>),
    /// Union (OR): document must satisfy AT LEAST ONE child plan.
    Any(Vec<QueryPlan>),
}

/// Compile a user pattern + options into a parity-matched `(QueryPlan, regex::bytes::Regex)`.
pub fn compile_query(pattern: &str, opts: &SearchOptions) -> Result<(QueryPlan, Regex), IndexError> {
    if pattern.len() > MAX_PATTERN_BYTES {
        return Err(IndexError::InvalidRegex(
            "pattern exceeds MAX_PATTERN_BYTES (8 KiB)".into(),
        ));
    }

    let effective = if opts.fixed_strings {
        regex_syntax::escape(pattern)
    } else {
        pattern.to_string()
    };

    let hir = ParserBuilder::new()
        .case_insensitive(opts.ignore_case)
        .multi_line(true)
        .crlf(true)
        .dot_matches_new_line(false)
        .unicode(true)
        .nest_limit(MAX_REGEX_NEST_LIMIT)
        .build()
        .parse(&effective)
        .map_err(|e| IndexError::InvalidRegex(e.to_string()))?;

    let re = RegexBuilder::new(&effective)
        .case_insensitive(opts.ignore_case)
        .multi_line(true)
        .crlf(true)
        .dot_matches_new_line(false)
        .unicode(true)
        .nest_limit(MAX_REGEX_NEST_LIMIT)
        .size_limit(MAX_REGEX_SIZE_LIMIT)
        .dfa_size_limit(MAX_REGEX_SIZE_LIMIT)
        .build()
        .map_err(|e| IndexError::InvalidRegex(e.to_string()))?;

    let plan = plan_hir(&hir);
    Ok((plan, re))
}

/// Extract all unique ASCII-lowercased 3-byte sliding windows from a byte slice.
pub fn extract_unique_trigrams_ascii_lower(bytes: &[u8]) -> Vec<[u8; 3]> {
    if bytes.len() < 3 {
        return Vec::new();
    }
    let mut trigrams: Vec<[u8; 3]> = Vec::with_capacity(bytes.len().min(4096));
    for w in bytes.windows(3) {
        trigrams.push([
            w[0].to_ascii_lowercase(),
            w[1].to_ascii_lowercase(),
            w[2].to_ascii_lowercase(),
        ]);
    }
    trigrams.sort_unstable();
    trigrams.dedup();
    trigrams
}

fn plan_from_folded_run(run: &[u8]) -> QueryPlan {
    if run.len() < 3 {
        return QueryPlan::FullScan;
    }
    let mut set: BTreeSet<[u8; 3]> = BTreeSet::new();
    for w in run.windows(3) {
        set.insert([w[0], w[1], w[2]]);
        if set.len() >= MAX_QUERY_TRIGRAMS {
            break;
        }
    }
    let items: Vec<QueryPlan> = set.into_iter().map(QueryPlan::Trigram).collect();
    simplify_all(items)
}

fn hir_single_folded_ascii_byte(hir: &Hir) -> Option<u8> {
    match hir.kind() {
        HirKind::Literal(lit) if lit.0.len() == 1 => Some(lit.0[0].to_ascii_lowercase()),
        HirKind::Class(Class::Unicode(cls)) => {
            let mut folded: Option<u8> = None;
            for r in cls.ranges() {
                let s = r.start() as u32;
                let e = r.end() as u32;
                if e > 0x7F {
                    return None;
                }
                for cp in s..=e {
                    let b = (cp as u8).to_ascii_lowercase();
                    match folded {
                        None => folded = Some(b),
                        Some(prev) if prev == b => {}
                        Some(_) => return None,
                    }
                }
            }
            folded
        }
        HirKind::Class(Class::Bytes(cls)) => {
            let mut folded: Option<u8> = None;
            for r in cls.ranges() {
                for b in r.start()..=r.end() {
                    let lb = b.to_ascii_lowercase();
                    match folded {
                        None => folded = Some(lb),
                        Some(prev) if prev == lb => {}
                        Some(_) => return None,
                    }
                }
            }
            folded
        }
        _ => None,
    }
}

fn plan_hir(hir: &Hir) -> QueryPlan {
    match hir.kind() {
        HirKind::Empty | HirKind::Look(_) => QueryPlan::FullScan,
        HirKind::Literal(lit) => {
            let folded: Vec<u8> = lit.0.iter().map(|b| b.to_ascii_lowercase()).collect();
            plan_from_folded_run(&folded)
        }
        HirKind::Class(Class::Unicode(cls)) if cls.ranges().is_empty() => QueryPlan::None,
        HirKind::Class(Class::Bytes(cls)) if cls.ranges().is_empty() => QueryPlan::None,
        HirKind::Class(_) => QueryPlan::FullScan,
        HirKind::Capture(cap) => plan_hir(&cap.sub),
        HirKind::Repetition(rep) => {
            if rep.min >= 1 {
                plan_hir(&rep.sub)
            } else {
                QueryPlan::FullScan
            }
        }
        HirKind::Concat(subs) => {
            let mut parts: Vec<QueryPlan> = Vec::new();
            let mut run: Vec<u8> = Vec::new();

            let flush_run = |run: &mut Vec<u8>, parts: &mut Vec<QueryPlan>| {
                if run.len() >= 3 {
                    parts.push(plan_from_folded_run(run));
                }
                run.clear();
            };

            for sub in subs {
                match sub.kind() {
                    HirKind::Literal(lit) => {
                        for &b in lit.0.iter() {
                            run.push(b.to_ascii_lowercase());
                        }
                    }
                    HirKind::Empty | HirKind::Look(_) => {}
                    HirKind::Capture(cap) => {
                        if let HirKind::Literal(lit) = cap.sub.kind() {
                            for &b in lit.0.iter() {
                                run.push(b.to_ascii_lowercase());
                            }
                        } else if let Some(b) = hir_single_folded_ascii_byte(&cap.sub) {
                            run.push(b);
                        } else {
                            flush_run(&mut run, &mut parts);
                            parts.push(plan_hir(&cap.sub));
                        }
                    }
                    _ => {
                        if let Some(b) = hir_single_folded_ascii_byte(sub) {
                            run.push(b);
                        } else {
                            flush_run(&mut run, &mut parts);
                            parts.push(plan_hir(sub));
                        }
                    }
                }
            }
            flush_run(&mut run, &mut parts);
            simplify_all(parts)
        }
        HirKind::Alternation(subs) => {
            if subs.is_empty() {
                return QueryPlan::None;
            }
            let branches: Vec<QueryPlan> = subs.iter().map(plan_hir).collect();
            simplify_any(branches)
        }
    }
}

fn simplify_all(items: Vec<QueryPlan>) -> QueryPlan {
    let mut flat = Vec::new();
    let mut seen_trigrams: BTreeSet<[u8; 3]> = BTreeSet::new();

    for item in items {
        match item {
            QueryPlan::None => return QueryPlan::None,
            QueryPlan::FullScan => {}
            QueryPlan::All(sub) => {
                for s in sub {
                    match s {
                        QueryPlan::None => return QueryPlan::None,
                        QueryPlan::FullScan => {}
                        QueryPlan::Trigram(tg) => {
                            if seen_trigrams.insert(tg) {
                                flat.push(QueryPlan::Trigram(tg));
                            }
                        }
                        other => flat.push(other),
                    }
                }
            }
            QueryPlan::Trigram(tg) => {
                if seen_trigrams.insert(tg) {
                    flat.push(QueryPlan::Trigram(tg));
                }
            }
            other => flat.push(other),
        }
    }

    let mut trigram_count = 0usize;
    flat.retain(|p| {
        if matches!(p, QueryPlan::Trigram(_)) {
            trigram_count += 1;
            trigram_count <= MAX_QUERY_TRIGRAMS
        } else {
            true
        }
    });

    match flat.len() {
        0 => QueryPlan::FullScan,
        1 => flat.into_iter().next().unwrap(),
        _ => QueryPlan::All(flat),
    }
}

fn simplify_any(items: Vec<QueryPlan>) -> QueryPlan {
    let mut flat = Vec::new();
    for item in items {
        match item {
            QueryPlan::FullScan => return QueryPlan::FullScan,
            QueryPlan::None => {}
            QueryPlan::Any(sub) => {
                for s in sub {
                    match s {
                        QueryPlan::FullScan => return QueryPlan::FullScan,
                        QueryPlan::None => {}
                        other => flat.push(other),
                    }
                }
            }
            other => flat.push(other),
        }
        if flat.len() > MAX_UNION_BRANCHES {
            return QueryPlan::FullScan;
        }
    }
    match flat.len() {
        0 => QueryPlan::None,
        1 => flat.into_iter().next().unwrap(),
        _ => QueryPlan::Any(flat),
    }
}

pub fn eval_plan(
    index: &ValidatedTrigramIndex,
    plan: &QueryPlan,
    include_binary: bool,
) -> Result<Vec<u32>, IndexError> {
    let base = eval_plan_inner(index, plan, include_binary)?;
    if matches!(plan, QueryPlan::None) {
        return Ok(Vec::new());
    }

    let mut extra = Vec::new();
    for doc_id in 0..index.doc_count() {
        let flags = index.doc(doc_id).doc_flags;
        let is_too_large = (flags & DOC_FLAG_TOO_LARGE) != 0;
        let is_binary = (flags & DOC_FLAG_BINARY) != 0;
        if is_too_large || (include_binary && is_binary) {
            extra.push(doc_id);
        }
    }
    let mut merged = if extra.is_empty() {
        base
    } else {
        union_sorted(&base, &extra)
    };

    if !include_binary {
        merged.retain(|&id| (index.doc(id).doc_flags & DOC_FLAG_BINARY) == 0);
    }
    Ok(merged)
}

fn eval_plan_inner(
    index: &ValidatedTrigramIndex,
    plan: &QueryPlan,
    include_binary: bool,
) -> Result<Vec<u32>, IndexError> {
    match plan {
        QueryPlan::None => Ok(Vec::new()),
        QueryPlan::FullScan => {
            let mut out = Vec::with_capacity(index.doc_count() as usize);
            for id in 0..index.doc_count() {
                if include_binary || (index.doc(id).doc_flags & DOC_FLAG_BINARY) == 0 {
                    out.push(id);
                }
            }
            Ok(out)
        }
        QueryPlan::Trigram(tg) => match index.lookup_trigram(*tg) {
            Some(ent) => index.decode_postings(ent),
            None => Ok(Vec::new()),
        },
        QueryPlan::All(subs) => {
            let mut direct_entries = Vec::new();
            let mut complex_subs = Vec::new();
            for s in subs {
                match s {
                    QueryPlan::Trigram(tg) => match index.lookup_trigram(*tg) {
                        Some(ent) => direct_entries.push(ent),
                        None => return Ok(Vec::new()),
                    },
                    other => complex_subs.push(other),
                }
            }
            direct_entries.sort_by_key(|e| e.post_len);

            let mut acc: Option<Vec<u32>> = None;
            for ent in direct_entries {
                let list = index.decode_postings(ent)?;
                acc = Some(match acc {
                    None => list,
                    Some(prev) => intersect_sorted(&prev, &list),
                });
                if acc.as_ref().is_some_and(Vec::is_empty) {
                    return Ok(Vec::new());
                }
            }
            for sub in complex_subs {
                let list = eval_plan_inner(index, sub, include_binary)?;
                acc = Some(match acc {
                    None => list,
                    Some(prev) => intersect_sorted(&prev, &list),
                });
                if acc.as_ref().is_some_and(Vec::is_empty) {
                    return Ok(Vec::new());
                }
            }
            Ok(acc.unwrap_or_default())
        }
        QueryPlan::Any(subs) => {
            let mut acc: Vec<u32> = Vec::new();
            for sub in subs {
                let list = eval_plan_inner(index, sub, include_binary)?;
                if acc.is_empty() {
                    acc = list;
                } else if !list.is_empty() {
                    acc = union_sorted(&acc, &list);
                }
            }
            Ok(acc)
        }
    }
}

pub fn intersect_sorted(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(a.len().min(b.len()));
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

pub fn union_sorted(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => {
                out.push(a[i]);
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(b[j]);
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}
