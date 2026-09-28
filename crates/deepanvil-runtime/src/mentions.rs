use std::path::{Path, PathBuf};

use std::fs;

use base64::Engine as _;
use nucleo::pattern::{Atom, AtomKind, CaseMatching, Normalization};
use nucleo::{Config as MatcherConfig, Matcher, Utf32Str};
use deepanvil_core::conversation::{ImageDetail, ImageInput, ImageSource};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_MENTION_BYTES: usize = 32 * 1024;
const MAX_MENTION_SOURCE_BYTES: usize = deepanvil_tools::file_admission::MAX_EDIT_FILE_BYTES;
const MAX_PLUGIN_MANIFEST_BYTES: usize = 1024 * 1024;
const MAX_INLINE_IMAGE_BYTES: usize = 5 * 1024 * 1024;
/// The longest signature `sniff_image_media_type` reads (WebP).
const IMAGE_SIGNATURE_BYTES: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MentionFileKind {
    File,
    Directory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MentionKind {
    File,
    Skill,
    Plugin,
    Resource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MentionSigil {
    At,
    Dollar,
}

impl MentionSigil {
    pub fn as_char(self) -> char {
        match self {
            Self::At => '@',
            Self::Dollar => '$',
        }
    }
}

impl MentionKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Skill => "skill",
            Self::Plugin => "plugin",
            Self::Resource => "resource",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MentionCandidate {
    pub id: String,
    pub kind: MentionKind,
    pub display: String,
    pub description: String,
    pub score: u32,
    pub indices: Vec<u32>,
    pub target: MentionTarget,
}

impl MentionCandidate {
    pub fn from_file_match(candidate: &deepanvil_file_search::SearchMatch) -> Self {
        let kind = match candidate.kind {
            deepanvil_file_search::MatchKind::File => MentionFileKind::File,
            deepanvil_file_search::MatchKind::Directory => MentionFileKind::Directory,
        };
        let target = MentionTarget::File {
            root: candidate.root.clone(),
            path: candidate.path.clone(),
            kind,
        };
        Self {
            id: target.stable_id(),
            kind: MentionKind::File,
            display: candidate.path.clone(),
            description: candidate.root.display().to_string(),
            score: candidate.score,
            indices: candidate.indices.clone(),
            target,
        }
    }

    pub fn is_directory(&self) -> bool {
        matches!(
            self.target,
            MentionTarget::File {
                kind: MentionFileKind::Directory,
                ..
            }
        )
    }
}

#[derive(Debug, Clone, Default)]
pub struct MentionCatalog {
    candidates: Vec<MentionCandidate>,
    errors: Vec<String>,
}

impl MentionCatalog {
    pub fn discover_skills(roots: &[PathBuf]) -> Self {
        let (deepanvil_home, agents_home) = skill_discovery_dirs_from_env();
        Self::discover_skills_with_dirs(roots, deepanvil_home.as_deref(), agents_home.as_deref())
    }

    pub fn discover(roots: &[PathBuf], mcp_registry: &deepanvil_mcp::McpRegistry) -> Self {
        let (deepanvil_home, agents_home) = skill_discovery_dirs_from_env();
        Self::discover_with_skill_dirs(
            roots,
            mcp_registry,
            deepanvil_home.as_deref(),
            agents_home.as_deref(),
        )
    }

    fn discover_with_skill_dirs(
        roots: &[PathBuf],
        mcp_registry: &deepanvil_mcp::McpRegistry,
        deepanvil_home: Option<&Path>,
        agents_home: Option<&Path>,
    ) -> Self {
        let roots = if roots.is_empty() {
            vec![std::env::current_dir().unwrap_or_default()]
        } else {
            roots.to_vec()
        };
        let mut catalog = Self::discover_skills_with_dirs(&roots, deepanvil_home, agents_home);
        let (plugins, plugin_errors) = discover_plugins(&roots);
        catalog.errors.extend(plugin_errors);
        catalog.candidates.extend(plugins.into_iter().map(|plugin| {
            let target = MentionTarget::Plugin {
                name: plugin.name.clone(),
                manifest_path: plugin.manifest_path,
            };
            MentionCandidate {
                id: target.stable_id(),
                kind: MentionKind::Plugin,
                display: plugin.display_name,
                description: plugin.description,
                score: 0,
                indices: Vec::new(),
                target,
            }
        }));
        let resources = mcp_registry.list_resources_with_errors(None);
        catalog.errors.extend(resources.errors);
        catalog
            .candidates
            .extend(resources.resources.into_iter().map(|resource| {
                let target = MentionTarget::Resource {
                    server: resource.server.clone(),
                    uri: resource.uri.clone(),
                };
                MentionCandidate {
                    id: target.stable_id(),
                    kind: MentionKind::Resource,
                    display: resource.name,
                    description: resource
                        .description
                        .unwrap_or_else(|| format!("{} · {}", resource.server, resource.uri)),
                    score: 0,
                    indices: Vec::new(),
                    target,
                }
            }));
        let templates = mcp_registry.list_resource_templates_with_errors(None);
        catalog.errors.extend(templates.errors);
        catalog
            .candidates
            .extend(templates.resource_templates.into_iter().map(|template| {
                let target = MentionTarget::ResourceTemplate {
                    server: template.server.clone(),
                    uri_template: template.uri_template.clone(),
                };
                MentionCandidate {
                    id: target.stable_id(),
                    kind: MentionKind::Resource,
                    display: template.name,
                    description: template.description.unwrap_or_else(|| {
                        format!("{} · {}", template.server, template.uri_template)
                    }),
                    score: 0,
                    indices: Vec::new(),
                    target,
                }
            }));
        catalog.candidates.sort_by(candidate_identity_order);
        catalog
            .candidates
            .dedup_by(|left, right| left.id == right.id);
        catalog
    }

    fn discover_skills_with_dirs(
        roots: &[PathBuf],
        deepanvil_home: Option<&Path>,
        agents_home: Option<&Path>,
    ) -> Self {
        let roots = if roots.is_empty() {
            vec![std::env::current_dir().unwrap_or_default()]
        } else {
            roots.to_vec()
        };
        let mut catalog = Self::default();
        for root in &roots {
            match deepanvil_tools::skills::discover_metadata(root, deepanvil_home, agents_home) {
                Ok(skills) => {
                    for skill in skills {
                        let target = MentionTarget::Skill {
                            id: skill.id.clone(),
                            path: skill.path.clone(),
                        };
                        catalog.candidates.push(MentionCandidate {
                            id: target.stable_id(),
                            kind: MentionKind::Skill,
                            display: skill.id,
                            description: if skill.description.is_empty() {
                                skill.name
                            } else {
                                format!("{} — {}", skill.name, skill.description)
                            },
                            score: 0,
                            indices: Vec::new(),
                            target,
                        });
                    }
                }
                Err(error) => catalog.errors.push(error),
            }
        }
        catalog.candidates.sort_by(candidate_identity_order);
        catalog
            .candidates
            .dedup_by(|left, right| left.id == right.id);
        catalog
    }

    pub fn candidates(&self) -> &[MentionCandidate] {
        &self.candidates
    }

    pub fn errors(&self) -> &[String] {
        &self.errors
    }

    pub fn search(&self, query: &str, limit: usize) -> Vec<MentionCandidate> {
        self.search_filtered(query, limit, |_| true)
    }

    pub fn search_kind(
        &self,
        query: &str,
        kind: MentionKind,
        limit: usize,
    ) -> Vec<MentionCandidate> {
        self.search_filtered(query, limit, |candidate| candidate.kind == kind)
    }

    pub fn search_all_kind(&self, query: &str, kind: MentionKind) -> Vec<MentionCandidate> {
        self.search_filtered(query, self.candidates.len().max(1), |candidate| {
            candidate.kind == kind
        })
    }

    fn search_filtered(
        &self,
        query: &str,
        limit: usize,
        include: impl Fn(&MentionCandidate) -> bool,
    ) -> Vec<MentionCandidate> {
        let limit = limit.max(1);
        if query.trim().is_empty() {
            return self
                .candidates
                .iter()
                .filter(|candidate| include(candidate))
                .take(limit)
                .cloned()
                .collect();
        }
        let atom = Atom::new(
            query.trim(),
            CaseMatching::Smart,
            Normalization::Smart,
            AtomKind::Fuzzy,
            false,
        );
        let mut matcher = Matcher::new(MatcherConfig::DEFAULT);
        let mut haystack_buf = Vec::new();
        let mut scored = Vec::new();
        for candidate in &self.candidates {
            if !include(candidate) {
                continue;
            }
            let mut candidate = candidate.clone();
            let haystack = Utf32Str::new(&candidate.display, &mut haystack_buf);
            let mut indices = Vec::new();
            let display_score = atom.indices(haystack, &mut matcher, &mut indices);
            let description_score = if display_score.is_none() {
                let description = Utf32Str::new(&candidate.description, &mut haystack_buf);
                atom.score(description, &mut matcher)
            } else {
                None
            };
            let Some(score) = display_score.or(description_score) else {
                continue;
            };
            candidate.score = u32::from(score)
                + exact_match_bonus(query, &candidate.display)
                + kind_score_bonus(candidate.kind);
            candidate.indices = indices;
            scored.push(candidate);
        }
        scored.sort_by(candidate_score_order);
        scored.truncate(limit);
        scored
    }
}

fn skill_discovery_dirs_from_env() -> (Option<PathBuf>, Option<PathBuf>) {
    let deepanvil_home = deepanvil_core::home::deepanvil_home();
    let agents_home = deepanvil_core::home::user_agents_home();
    (deepanvil_home, agents_home)
}

pub fn merge_candidates(
    query: &str,
    static_candidates: Vec<MentionCandidate>,
    file_candidates: Vec<MentionCandidate>,
    limit: usize,
) -> Vec<MentionCandidate> {
    let mut merged = Vec::new();
    if query.is_empty() {
        let static_head = static_candidates.len().min(4);
        merged.extend(static_candidates.iter().take(static_head).cloned());
        merged.extend(file_candidates);
        merged.extend(static_candidates.into_iter().skip(static_head));
    } else {
        merged.extend(static_candidates);
        merged.extend(file_candidates);
        merged.sort_by(|left, right| right.score.cmp(&left.score));
    }
    let mut seen = std::collections::HashSet::new();
    merged.retain(|candidate| seen.insert(candidate.id.clone()));
    merged.truncate(limit.max(1));
    merged
}

fn candidate_score_order(left: &MentionCandidate, right: &MentionCandidate) -> std::cmp::Ordering {
    right
        .score
        .cmp(&left.score)
        .then_with(|| candidate_identity_order(left, right))
}

fn candidate_identity_order(
    left: &MentionCandidate,
    right: &MentionCandidate,
) -> std::cmp::Ordering {
    mention_kind_order(left.kind)
        .cmp(&mention_kind_order(right.kind))
        .then_with(|| {
            left.display
                .to_lowercase()
                .cmp(&right.display.to_lowercase())
        })
        .then_with(|| left.id.cmp(&right.id))
}

fn mention_kind_order(kind: MentionKind) -> u8 {
    match kind {
        MentionKind::Skill => 0,
        MentionKind::Plugin => 1,
        MentionKind::Resource => 2,
        MentionKind::File => 3,
    }
}

fn exact_match_bonus(query: &str, display: &str) -> u32 {
    if query == display {
        10_000
    } else if query.eq_ignore_ascii_case(display) {
        9_000
    } else if display.to_lowercase().starts_with(&query.to_lowercase()) {
        2_000
    } else {
        0
    }
}

fn kind_score_bonus(kind: MentionKind) -> u32 {
    match kind {
        MentionKind::Skill => 30,
        MentionKind::Plugin => 20,
        MentionKind::Resource => 10,
        MentionKind::File => 0,
    }
}

#[derive(Debug)]
struct DiscoveredPlugin {
    name: String,
    display_name: String,
    description: String,
    manifest_path: PathBuf,
}

#[derive(Debug, Deserialize)]
struct PluginManifest {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    interface: PluginInterface,
}

#[derive(Debug, Default, Deserialize)]
struct PluginInterface {
    #[serde(rename = "displayName")]
    display_name: Option<String>,
    #[serde(rename = "shortDescription")]
    short_description: Option<String>,
}

fn discover_plugins(roots: &[PathBuf]) -> (Vec<DiscoveredPlugin>, Vec<String>) {
    let mut plugins = Vec::new();
    let mut errors = Vec::new();
    for root in roots {
        let mut project_names = std::collections::HashSet::new();
        for directory in deepanvil_core::project_dirs::project_state_dirs_for_read(root) {
            let mut discovered = read_plugins(&directory.join("plugins"), &mut errors);
            discovered.retain(|plugin| !project_names.contains(&plugin.name));
            project_names.extend(discovered.iter().map(|plugin| plugin.name.clone()));
            plugins.extend(discovered);
        }
        plugins.extend(read_plugins(&root.join(".codex/plugins"), &mut errors));
    }
    if let Some(home) = deepanvil_core::home::deepanvil_home() {
        plugins.extend(read_plugins(&home.join("plugins"), &mut errors));
    }
    plugins.sort_by(|left, right| {
        left.name
            .cmp(&right.name)
            .then_with(|| left.manifest_path.cmp(&right.manifest_path))
    });
    plugins.dedup_by(|left, right| left.manifest_path == right.manifest_path);
    (plugins, errors)
}

fn read_plugins(root: &Path, errors: &mut Vec<String>) -> Vec<DiscoveredPlugin> {
    let mut plugins = Vec::new();
    if root.is_dir() {
        for entry in walkdir::WalkDir::new(root)
            .follow_links(false)
            .max_depth(8)
            .into_iter()
            .filter_map(Result::ok)
        {
            let path = entry.path();
            if !entry.file_type().is_file()
                || path.file_name().and_then(|name| name.to_str()) != Some("plugin.json")
                || path
                    .parent()
                    .and_then(Path::file_name)
                    .and_then(|name| name.to_str())
                    != Some(".codex-plugin")
            {
                continue;
            }
            let content = match deepanvil_tools::file_admission::read_text_file_with_limit(
                path,
                MAX_PLUGIN_MANIFEST_BYTES,
                || false,
            ) {
                Ok(content) => content,
                Err(error) => {
                    errors.push(format!("failed to read plugin {}: {error}", path.display()));
                    continue;
                }
            };
            let manifest = match serde_json::from_str::<PluginManifest>(&content) {
                Ok(manifest) if !manifest.name.trim().is_empty() => manifest,
                Ok(_) => {
                    errors.push(format!("plugin {} has an empty name", path.display()));
                    continue;
                }
                Err(error) => {
                    errors.push(format!("invalid plugin {}: {error}", path.display()));
                    continue;
                }
            };
            plugins.push(DiscoveredPlugin {
                display_name: manifest
                    .interface
                    .display_name
                    .unwrap_or_else(|| manifest.name.clone()),
                description: manifest
                    .interface
                    .short_description
                    .filter(|value| !value.is_empty())
                    .unwrap_or(manifest.description),
                name: manifest.name,
                manifest_path: path.canonicalize().unwrap_or_else(|_| path.to_path_buf()),
            });
        }
    }
    plugins
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MentionTarget {
    File {
        root: PathBuf,
        path: String,
        kind: MentionFileKind,
    },
    Skill {
        id: String,
        path: PathBuf,
    },
    Plugin {
        name: String,
        manifest_path: PathBuf,
    },
    Resource {
        server: String,
        uri: String,
    },
    ResourceTemplate {
        server: String,
        uri_template: String,
    },
}

impl MentionTarget {
    pub fn stable_id(&self) -> String {
        let mut hasher = Sha256::new();
        hash_stable_component(&mut hasher, b"deepanvil-mention-target-v1");
        let kind = match self {
            Self::File { root, path, kind } => {
                hash_stable_component(&mut hasher, b"file");
                hash_stable_component(&mut hasher, root.as_os_str().as_encoded_bytes());
                hash_stable_component(&mut hasher, path.as_bytes());
                hash_stable_component(
                    &mut hasher,
                    match kind {
                        MentionFileKind::File => b"file",
                        MentionFileKind::Directory => b"directory",
                    },
                );
                "file"
            }
            Self::Skill { id, path } => {
                hash_stable_component(&mut hasher, b"skill");
                hash_stable_component(&mut hasher, id.as_bytes());
                hash_stable_component(&mut hasher, path.as_os_str().as_encoded_bytes());
                "skill"
            }
            Self::Plugin {
                name,
                manifest_path,
            } => {
                hash_stable_component(&mut hasher, b"plugin");
                hash_stable_component(&mut hasher, name.as_bytes());
                hash_stable_component(&mut hasher, manifest_path.as_os_str().as_encoded_bytes());
                "plugin"
            }
            Self::Resource { server, uri } => {
                hash_stable_component(&mut hasher, b"resource");
                hash_stable_component(&mut hasher, server.as_bytes());
                hash_stable_component(&mut hasher, uri.as_bytes());
                "resource"
            }
            Self::ResourceTemplate {
                server,
                uri_template,
            } => {
                hash_stable_component(&mut hasher, b"resource_template");
                hash_stable_component(&mut hasher, server.as_bytes());
                hash_stable_component(&mut hasher, uri_template.as_bytes());
                "resource_template"
            }
        };
        format!("{kind}:{}", deepanvil_core::hex::lower(&hasher.finalize()))
    }
}

fn hash_stable_component(hasher: &mut Sha256, component: &[u8]) {
    hasher.update((component.len() as u64).to_be_bytes());
    hasher.update(component);
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MentionBinding {
    pub start: usize,
    pub end: usize,
    pub visible: String,
    pub target: MentionTarget,
}

/// Where one edit of the person's is, as [`MentionBindings::reconcile_edit`]
/// reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlacedEdit {
    /// What it took, in the text before it.
    pub removed: std::ops::Range<usize>,
    /// What it put in, in the text after it.
    pub put: std::ops::Range<usize>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "SavedMentionBindings")]
pub struct MentionBindings {
    text: String,
    bindings: Vec<MentionBinding>,
    /// The byte ranges of the text the person did not type, such as an MCP
    /// prompt's: run as instructions, but nothing in them invokes a skill.
    /// Edits move them as they move bindings.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    untyped_ranges: Vec<(usize, usize)>,
}

/// Bindings as a queue saved them. One saved before the ranges marked a
/// whole message `untyped`; one saved before that had neither.
#[derive(Deserialize)]
struct SavedMentionBindings {
    text: String,
    bindings: Vec<MentionBinding>,
    #[serde(default)]
    untyped: bool,
    #[serde(default)]
    untyped_ranges: Vec<(usize, usize)>,
}

impl From<SavedMentionBindings> for MentionBindings {
    fn from(saved: SavedMentionBindings) -> Self {
        let mut state = Self {
            untyped_ranges: if saved.untyped && saved.untyped_ranges.is_empty() {
                vec![(0, saved.text.len())]
            } else {
                saved.untyped_ranges
            },
            text: saved.text,
            bindings: saved.bindings,
        };
        state.retain_valid_untyped();
        state
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExpandedPrompt {
    pub text: String,
    pub images: Vec<ImageInput>,
    /// What of `text` the person typed, when not all of it.
    pub typed: Option<deepanvil_core::conversation::TypedParts>,
}

impl MentionBindings {
    pub fn new(text: &str) -> Self {
        Self {
            text: text.to_string(),
            bindings: Vec::new(),
            untyped_ranges: Vec::new(),
        }
    }

    /// For `text` the person did not type, such as what an MCP prompt
    /// returned: arguments they gave it come back inside it.
    pub fn untyped(text: &str) -> Self {
        Self::new(text).with_untyped_ranges(std::iter::once(0..text.len()))
    }

    /// Whether the person typed none of the text.
    pub fn is_untyped(&self) -> bool {
        !self.text.is_empty() && self.untyped_ranges == [(0, self.text.len())]
    }

    /// The byte ranges of the text the person did not type, in order.
    pub fn untyped_ranges(&self) -> impl Iterator<Item = std::ops::Range<usize>> + '_ {
        self.untyped_ranges.iter().map(|&(start, end)| start..end)
    }

    /// These bindings, with `ranges` of their text marked as not typed too:
    /// for a text rebuilt from others, each with its own.
    pub fn with_untyped_ranges(
        mut self,
        ranges: impl IntoIterator<Item = std::ops::Range<usize>>,
    ) -> Self {
        self.untyped_ranges
            .extend(ranges.into_iter().map(|range| (range.start, range.end)));
        self.retain_valid_untyped();
        self
    }

    /// What of the text the person typed, when not all of it.
    pub fn typed_parts(&self) -> Option<deepanvil_core::conversation::TypedParts> {
        if self.untyped_ranges.is_empty() {
            return None;
        }
        let mut typed = Vec::with_capacity(self.untyped_ranges.len() + 1);
        let mut next = 0;
        for &(start, end) in &self.untyped_ranges {
            typed.push(next..start);
            next = end;
        }
        typed.push(next..self.text.len());
        Some(deepanvil_core::conversation::TypedParts::new(typed))
    }

    /// Fresh bindings for `text`, all of it typed: rebuilding bindings for a
    /// text made from others, carry what each did not type with
    /// [`Self::with_untyped_ranges`].
    pub fn from_bindings(text: &str, bindings: Vec<MentionBinding>) -> Self {
        let mut state = Self {
            text: text.to_string(),
            bindings,
            untyped_ranges: Vec::new(),
        };
        state.retain_valid();
        state
    }

    pub fn bindings(&self) -> &[MentionBinding] {
        &self.bindings
    }

    pub fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }

    /// Whether the text may go as text alone, as a steer goes: it binds no
    /// mention and the person typed all of it.
    pub fn is_plain_text(&self) -> bool {
        self.bindings.is_empty() && self.untyped_ranges.is_empty()
    }

    pub fn clear(&mut self) {
        self.text.clear();
        self.bindings.clear();
        self.untyped_ranges.clear();
    }

    /// The text these bindings are for.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Moves the bindings onto `next`, a text the previous one became by
    /// some change: read as one edit, at the place its two texts differ.
    /// Where DeepAnvil changes the text itself it says where, with
    /// [`Self::replace_range`] or [`Self::trim`]. A change made in more than
    /// one place at once is not one edit: what the person did not type of
    /// it stays untyped where it is found whole in the new text.
    pub fn reconcile(&mut self, next: &str) {
        self.reconcile_placed(next, None);
    }

    /// As [`Self::reconcile`], for a change the person made in the input,
    /// `cursor` being where its cursor is in `next` afterwards. Where the
    /// same change reads at more than one place, such as `$lint ` typed
    /// before a `$`, it is the one that ends at the cursor, as typing,
    /// pasting and deleting leave it.
    pub fn reconcile_at(&mut self, next: &str, cursor: usize) {
        self.reconcile_placed(next, Some(cursor));
    }

    /// As [`Self::reconcile_at`], for text the person put in in place of
    /// `replaced`, a range of the text before: what they had selected, or
    /// the empty range at their cursor. When `next` is the text with that
    /// range replaced, that is the edit, and all it put in is typed, also
    /// where it begins or ends like what it replaced. Else it is read at
    /// `cursor`, where the cursor is after it.
    pub fn reconcile_replacing(
        &mut self,
        next: &str,
        replaced: std::ops::Range<usize>,
        cursor: usize,
    ) {
        self.reconcile_edit(next, Some(replaced), cursor);
    }

    /// One edit of the person's: as [`Self::reconcile_replacing`] reads it
    /// when `replaced` is given, else as [`Self::reconcile_at`]. Gives where
    /// it is, `None` when the text is the same.
    pub fn reconcile_edit(
        &mut self,
        next: &str,
        replaced: Option<std::ops::Range<usize>>,
        cursor: usize,
    ) -> Option<PlacedEdit> {
        if self.text == next {
            return None;
        }
        if let Some(replaced) = replaced
            && let Some(put_end) = self.replaced_by(next, &replaced)
        {
            let edit = PlacedEdit {
                removed: replaced.clone(),
                put: replaced.start..put_end,
            };
            let put = next[edit.put.clone()].to_string();
            self.replace_range(replaced, &put);
            return Some(edit);
        }
        self.reconcile_placed(next, Some(cursor))
    }

    /// Where what replaced `replaced` ends in `next`, when `next` is the
    /// text with that range replaced.
    fn replaced_by(&self, next: &str, replaced: &std::ops::Range<usize>) -> Option<usize> {
        let previous = self.text.as_str();
        let kept_after = previous.len().checked_sub(replaced.end)?;
        let put_end = next.len().checked_sub(kept_after)?;
        (replaced.start <= replaced.end
            && replaced.start <= put_end
            && previous.is_char_boundary(replaced.start)
            && previous.is_char_boundary(replaced.end)
            && next.is_char_boundary(replaced.start)
            && next.is_char_boundary(put_end)
            && next.as_bytes()[..replaced.start] == previous.as_bytes()[..replaced.start]
            && next.as_bytes()[put_end..] == previous.as_bytes()[replaced.end..])
            .then_some(put_end)
    }

    fn reconcile_placed(&mut self, next: &str, cursor: Option<usize>) -> Option<PlacedEdit> {
        if self.text == next {
            return None;
        }
        let (old_start, old_end, new_end) = self.placed_change(next, cursor);
        let edit = PlacedEdit {
            removed: old_start..old_end,
            put: old_start..new_end,
        };
        let (kept, placed) =
            self.untyped_kept_through(old_start, old_end, &next[old_start..new_end]);
        // A change DeepAnvil cannot place as one edit, such as line breaks that
        // changed in several places, may hold any of the untyped text it
        // cuts: all it put in stays untyped. Only the person's edit, read at
        // its cursor, is theirs.
        let kept = if cursor.is_none() && !placed && new_end > old_start {
            vec![(old_start, new_end)]
        } else {
            kept
        };
        self.apply_edit(old_start, old_end, new_end, next);
        if !kept.is_empty() {
            self.untyped_ranges.extend(kept);
            self.retain_valid_untyped();
        }
        Some(edit)
    }

    /// Where the one edit that makes `next` of the text is. The place
    /// [`changed_range`] finds is the last the same change can read at: a
    /// change next to text like its own, such as `$lint ` typed before a
    /// `$`, reads at places before it too. Of those, the one that ends at
    /// the cursor, else the first that cuts the fewest untyped ranges and
    /// bindings, and then untyped words.
    fn placed_change(&self, next: &str, cursor: Option<usize>) -> (usize, usize, usize) {
        let previous = self.text.as_str();
        let found = changed_range(previous, next);
        let (start, old_end, new_end) = found;
        let (removed, inserted) = (old_end - start, new_end - start);
        let mut best = (self.cuts(start, old_end), found);
        if cursor == Some(new_end) || (cursor.is_none() && best.0 == (0, 0)) {
            return found;
        }
        let (old, new) = (previous.as_bytes(), next.as_bytes());
        let mut at = start;
        while at > 0 && old[at - 1 + removed] == new[at - 1 + inserted] {
            at -= 1;
            let placement = (at, at + removed, at + inserted);
            if !previous.is_char_boundary(placement.0)
                || !previous.is_char_boundary(placement.1)
                || !next.is_char_boundary(placement.2)
            {
                continue;
            }
            if cursor == Some(placement.2) {
                return placement;
            }
            let cuts = self.cuts(placement.0, placement.1);
            if cuts < best.0 {
                best = (cuts, placement);
            }
        }
        best.1
    }

    /// How many untyped ranges and bindings a change of `start..end` of the
    /// text cuts into, and then at how many of its ends it cuts an untyped
    /// word.
    fn cuts(&self, start: usize, end: usize) -> (usize, usize) {
        let cuts_into = |from: usize, to: usize| end > from && start < to;
        let ranges = self
            .untyped_ranges
            .iter()
            .filter(|&&(from, to)| cuts_into(from, to))
            .count()
            + self
                .bindings
                .iter()
                .filter(|binding| cuts_into(binding.start, binding.end))
                .count();
        let text = self.text.as_str();
        let inside_a_word = |at: usize| {
            self.untyped_ranges
                .iter()
                .any(|&(from, to)| from < at && at < to)
                && text[..at]
                    .chars()
                    .next_back()
                    .is_some_and(|c| !c.is_whitespace())
                && text[at..]
                    .chars()
                    .next()
                    .is_some_and(|c| !c.is_whitespace())
        };
        let words =
            usize::from(inside_a_word(start)) + usize::from(end != start && inside_a_word(end));
        (ranges, words)
    }

    /// Replaces `range` of the text with `replacement`: an edit whose place
    /// is known, such as a trim's or an expanded paste's. What it puts in
    /// is typed, as a binding's text typed over is.
    pub fn replace_range(&mut self, range: std::ops::Range<usize>, replacement: &str) {
        if range.start > range.end
            || self.text.get(range.clone()).is_none()
            || (range.is_empty() && replacement.is_empty())
        {
            return;
        }
        let mut next = self.text.clone();
        next.replace_range(range.clone(), replacement);
        self.apply_edit(
            range.start,
            range.end,
            range.start + replacement.len(),
            &next,
        );
    }

    /// Trims white space from both ends of the text, as [`str::trim`] does:
    /// two edits, one at each end.
    pub fn trim(&mut self) {
        let end = self.text.trim_end().len();
        self.replace_range(end..self.text.len(), "");
        let start = self.text.len() - self.text.trim_start().len();
        self.replace_range(0..start, "");
    }

    /// Makes each line break of the text `\n`, as the input holds it: a
    /// `\r\n` and a lone `\r` become `\n`, each untyped where the break it
    /// replaces was, and the ranges and bindings move along.
    pub fn normalize_line_breaks(&mut self) {
        if !self.text.contains('\r') {
            return;
        }
        // Where each `\r\n` that loses its `\r` is.
        let pairs = self
            .text
            .match_indices("\r\n")
            .map(|(at, _)| at)
            .collect::<Vec<_>>();
        let gone_before = |at: usize| pairs.partition_point(|&pair| pair + 1 < at);
        let inside_a_pair = |at: usize| at > 0 && pairs.binary_search(&(at - 1)).is_ok();
        // A start between `\r` and `\n` moves to before the break, an end
        // there to after it.
        let start = |at: usize| at - gone_before(at) - usize::from(inside_a_pair(at));
        let end = |at: usize| at - gone_before(at);
        for range in &mut self.untyped_ranges {
            *range = (start(range.0), end(range.1));
        }
        for binding in &mut self.bindings {
            binding.start = start(binding.start);
            binding.end = end(binding.end);
        }
        self.text = normalize_line_breaks(&self.text);
        self.retain_valid();
    }

    /// What of the untyped text the change of `old_start..old_end` into
    /// `inserted` keeps whole, in the new text: the same text typed around
    /// on both sides, a whole untyped range found again, or the rest when
    /// only white space went at either end. And whether that places all the
    /// untyped text the change cuts: what it removes, or the range it puts
    /// text inside of.
    fn untyped_kept_through(
        &self,
        old_start: usize,
        old_end: usize,
        inserted: &str,
    ) -> (Vec<(usize, usize)>, bool) {
        let removed = &self.text[old_start..old_end];
        if inserted.is_empty() {
            return (Vec::new(), true);
        }
        if removed.is_empty() {
            let inside = self
                .untyped_ranges
                .iter()
                .any(|&(start, end)| start < old_start && old_start < end);
            return (Vec::new(), !inside);
        }
        let pieces = self
            .untyped_ranges
            .iter()
            .map(|&(start, end)| (start.max(old_start), end.min(old_end), start, end))
            .filter(|&(start, end, ..)| start < end)
            .collect::<Vec<_>>();
        if pieces.is_empty() {
            return (Vec::new(), true);
        }
        // Typed on both sides of it.
        if let Some(offset) = inserted.find(removed) {
            let kept = pieces
                .iter()
                .map(|&(start, end, ..)| (start + offset, end + offset))
                .collect();
            return (kept, true);
        }
        // Only white space went at either end, as a trim takes it.
        if let Some(offset) = removed
            .match_indices(inserted)
            .map(|(offset, _)| offset)
            .find(|&offset| {
                removed[..offset].trim().is_empty()
                    && removed[offset + inserted.len()..].trim().is_empty()
            })
        {
            let (kept_start, kept_end) = (old_start + offset, old_start + offset + inserted.len());
            let kept = pieces
                .iter()
                .map(|&(start, end, ..)| {
                    (start.max(kept_start) - offset, end.min(kept_end) - offset)
                })
                .filter(|&(start, end)| start < end)
                .collect();
            return (kept, true);
        }
        // A whole untyped range found again, in the same order.
        let mut from = 0;
        let mut kept = Vec::new();
        let mut placed = true;
        for &(start, end, range_start, range_end) in &pieces {
            if (start, end) != (range_start, range_end) {
                placed = false;
                continue;
            }
            let text = &self.text[start..end];
            if let Some(found) = inserted[from..].find(text) {
                let at = old_start + from + found;
                kept.push((at, at + text.len()));
                from += found + text.len();
            } else {
                placed = false;
            }
        }
        (kept, placed)
    }

    /// Replaces `old_start..old_end` of the text with what `next` has at
    /// `old_start..new_end`, `next` being the whole new text.
    fn apply_edit(&mut self, old_start: usize, old_end: usize, new_end: usize, next: &str) {
        let removed = old_end.saturating_sub(old_start);
        let inserted = new_end.saturating_sub(old_start);
        let delta = inserted as isize - removed as isize;
        self.bindings.retain_mut(|binding| {
            if old_end <= binding.start {
                binding.start = binding.start.saturating_add_signed(delta);
                binding.end = binding.end.saturating_add_signed(delta);
                true
            } else {
                old_start >= binding.end
            }
        });
        // What the person did not type moves as a binding does. Text they
        // type before or after it, or in place of some of it, is theirs: an
        // edit inside it leaves the rest of it untyped, and one over all of
        // it removes it.
        let mut untyped = Vec::with_capacity(self.untyped_ranges.len() + 1);
        for &(start, end) in &self.untyped_ranges {
            if old_end <= start {
                untyped.push((
                    start.saturating_add_signed(delta),
                    end.saturating_add_signed(delta),
                ));
            } else if old_start >= end {
                untyped.push((start, end));
            } else {
                untyped.push((start, old_start));
                untyped.push((new_end, end.saturating_add_signed(delta)));
            }
        }
        self.untyped_ranges = untyped;
        self.text.clear();
        self.text.push_str(next);
        self.retain_valid();
    }

    pub fn apply_selection(&mut self, previous: &str, edit: &MentionEdit, target: MentionTarget) {
        self.reconcile(previous);
        // The person's choice, put in place of their token: one edit, from
        // the token's start to where the text after it begins again.
        let start = edit.replacement_start;
        let kept_after = previous
            .bytes()
            .rev()
            .zip(edit.text.bytes().rev())
            .take_while(|(left, right)| left == right)
            .count()
            .min(previous.len().saturating_sub(start))
            .min(edit.text.len().saturating_sub(edit.replacement_end));
        let (old_end, new_end) = (previous.len() - kept_after, edit.text.len() - kept_after);
        if previous.get(..start) == edit.text.get(..start)
            && previous.is_char_boundary(old_end)
            && edit.text.is_char_boundary(new_end)
        {
            self.replace_range(start..old_end, &edit.text[start..new_end]);
        }
        self.reconcile(&edit.text);
        let visible = edit.text[edit.replacement_start..edit.replacement_end].to_string();
        self.bindings.push(MentionBinding {
            start: edit.replacement_start,
            end: edit.replacement_end,
            visible,
            target,
        });
        self.bindings.sort_by_key(|binding| binding.start);
        self.retain_valid();
    }

    fn retain_valid_untyped(&mut self) {
        let text = &self.text;
        let mut ranges = std::mem::take(&mut self.untyped_ranges)
            .into_iter()
            .filter(|&(start, end)| {
                start < end
                    && end <= text.len()
                    && text.is_char_boundary(start)
                    && text.is_char_boundary(end)
            })
            .collect::<Vec<_>>();
        ranges.sort_unstable();
        for (start, end) in ranges {
            match self.untyped_ranges.last_mut() {
                Some((_, last_end)) if start <= *last_end => *last_end = (*last_end).max(end),
                _ => self.untyped_ranges.push((start, end)),
            }
        }
    }

    fn retain_valid(&mut self) {
        self.retain_valid_untyped();
        self.bindings.retain(|binding| {
            binding.start < binding.end
                && binding.end <= self.text.len()
                && self.text.is_char_boundary(binding.start)
                && self.text.is_char_boundary(binding.end)
                && self.text[binding.start..binding.end] == binding.visible
        });
        self.bindings.sort_by_key(|binding| binding.start);
        let mut previous_end = 0;
        self.bindings.retain(|binding| {
            if binding.start < previous_end {
                return false;
            }
            previous_end = binding.end;
            true
        });
    }
}

/// `text` with each line break as `\n`, as the input holds it: a `\r\n` and
/// a lone `\r` become `\n`.
pub fn normalize_line_breaks(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

fn changed_range(previous: &str, next: &str) -> (usize, usize, usize) {
    let prefix = previous
        .bytes()
        .zip(next.bytes())
        .take_while(|(left, right)| left == right)
        .count();
    let mut prefix = prefix;
    while !previous.is_char_boundary(prefix) || !next.is_char_boundary(prefix) {
        prefix = prefix.saturating_sub(1);
    }
    let old_tail = &previous[prefix..];
    let new_tail = &next[prefix..];
    let suffix = old_tail
        .bytes()
        .rev()
        .zip(new_tail.bytes().rev())
        .take_while(|(left, right)| left == right)
        .count();
    let mut old_end = previous.len().saturating_sub(suffix);
    let mut new_end = next.len().saturating_sub(suffix);
    while !previous.is_char_boundary(old_end) || !next.is_char_boundary(new_end) {
        old_end = old_end.saturating_add(1).min(previous.len());
        new_end = new_end.saturating_add(1).min(next.len());
    }
    (prefix, old_end, new_end)
}

/// The tool a mentioned MCP resource is marked with, as `read_mcp_resource`
/// marks the same read.
const RESOURCE_READ_TOOL: &str = "read_mcp_resource";

/// What the MCP resources a person mentioned brought into a prompt from
/// outside the workspace. Other marked text in a prompt, such as a recurring
/// run's notes, was counted where DeepAnvil wrote it and is not counted again.
pub(crate) fn mentioned_resource_reads(
    prompt: &str,
) -> Vec<deepanvil_core::external_content::ExternalSource> {
    // Every closed block counts, one inside another too: workspace files
    // mentioned around a resource could otherwise forge a block around it.
    deepanvil_core::external_content::sources_marked_anywhere(prompt)
        .into_iter()
        .filter(|source| {
            source
                .label()
                .strip_prefix(RESOURCE_READ_TOOL)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(' '))
        })
        .collect()
}

/// What of an expanded prompt a person typed, when not all of it: the input,
/// which expansion puts first, with what the mentions attached after it,
/// less what `bindings` say they did not type of the input.
pub fn expansion_typed_parts(
    input: &str,
    bindings: &MentionBindings,
    expanded: &str,
) -> Option<deepanvil_core::conversation::TypedParts> {
    use deepanvil_core::conversation::TypedParts;
    let typed_input = if bindings.untyped_ranges.is_empty() {
        None
    } else if bindings.text == input {
        bindings.typed_parts()
    } else {
        // Bindings kept for another text move onto this one as an edit
        // moves them.
        let mut moved = bindings.clone();
        moved.reconcile(input);
        moved.typed_parts()
    };
    if let Some(typed_input) = typed_input {
        Some(if expanded.starts_with(input) {
            typed_input
        } else {
            TypedParts::none()
        })
    } else if expanded == input {
        None
    } else if expanded.starts_with(input) {
        Some(TypedParts::one(0..input.len()))
    } else {
        Some(TypedParts::none())
    }
}

pub fn expand_mentions(
    input: &str,
    bindings: &MentionBindings,
    cwd: &Path,
    workspace_roots: &[PathBuf],
    mcp_registry: &deepanvil_mcp::McpRegistry,
) -> Result<String, String> {
    let (deepanvil_home, agents_home) = skill_discovery_dirs_from_env();
    expand_mentions_with_skill_dirs(
        input,
        bindings,
        cwd,
        workspace_roots,
        mcp_registry,
        deepanvil_home.as_deref(),
        agents_home.as_deref(),
    )
}

pub fn expand_mentions_for_model(
    input: &str,
    bindings: &MentionBindings,
    cwd: &Path,
    workspace_roots: &[PathBuf],
    mcp_registry: &deepanvil_mcp::McpRegistry,
) -> Result<ExpandedPrompt, String> {
    let (deepanvil_home, agents_home) = skill_discovery_dirs_from_env();
    let valid_bindings = bindings.bindings().iter().filter(|binding| {
        binding.end <= input.len()
            && input.is_char_boundary(binding.start)
            && input.is_char_boundary(binding.end)
            && input[binding.start..binding.end] == binding.visible
    });
    let mut text_blocks = Vec::new();
    let mut images = Vec::new();
    let mut inline_image_bytes = 0usize;
    let mut seen_targets = std::collections::HashSet::new();
    for binding in valid_bindings {
        if !seen_targets.insert(binding.target.stable_id()) {
            continue;
        }
        if let Some(image) = image_input_for_target(&binding.target, cwd, workspace_roots)? {
            if let ImageSource::Base64 { data, .. } = &image.source {
                inline_image_bytes =
                    inline_image_bytes.saturating_add(data.len().saturating_mul(3) / 4);
                if inline_image_bytes > MAX_INLINE_IMAGE_BYTES {
                    return Err(format!(
                        "attached images exceed DeepAnvil's {} MiB inline limit",
                        MAX_INLINE_IMAGE_BYTES / (1024 * 1024)
                    ));
                }
            }
            images.push(image);
            text_blocks.push(format!("[Attached image: {}]", binding.visible));
        } else {
            text_blocks.push(expand_bound_target(
                &binding.target,
                cwd,
                workspace_roots,
                mcp_registry,
                deepanvil_home.as_deref(),
                agents_home.as_deref(),
            )?);
        }
    }
    let text = append_mention_blocks(input, text_blocks)?;
    Ok(ExpandedPrompt {
        typed: expansion_typed_parts(input, bindings, &text),
        text,
        images,
    })
}

fn image_input_for_target(
    target: &MentionTarget,
    cwd: &Path,
    workspace_roots: &[PathBuf],
) -> Result<Option<ImageInput>, String> {
    let MentionTarget::File { root, path, kind } = target else {
        return Ok(None);
    };
    if *kind != MentionFileKind::File {
        return Ok(None);
    }
    let root = root
        .canonicalize()
        .map_err(|error| format!("failed to resolve mention root: {error}"))?;
    if !allowed_workspace_roots(cwd, workspace_roots).contains(&root) {
        return Err(format!(
            "bound mention root {} is outside the active workspaces",
            root.display()
        ));
    }
    let resolved = root
        .join(path)
        .canonicalize()
        .map_err(|error| format!("failed to resolve bound @{path}: {error}"))?;
    if !resolved.starts_with(&root) || !resolved.is_file() {
        return Err(format!("bound @{path} is not a file inside its workspace"));
    }
    // The kind of file comes before the image limit: a large text or log
    // file is no image, and the text path attaches it cut short.
    let mut head = Vec::with_capacity(IMAGE_SIGNATURE_BYTES);
    fs::File::open(&resolved)
        .and_then(|file| {
            std::io::Read::read_to_end(
                &mut std::io::Read::take(file, IMAGE_SIGNATURE_BYTES as u64),
                &mut head,
            )
        })
        .map_err(|error| format!("failed to read bound @{path}: {error}"))?;
    if sniff_image_media_type(&head).is_none() {
        return Ok(None);
    }
    let metadata = fs::metadata(&resolved)
        .map_err(|error| format!("failed to inspect bound @{path}: {error}"))?;
    if metadata.len() > MAX_INLINE_IMAGE_BYTES as u64 {
        return Err(format!(
            "bound image @{path} exceeds DeepAnvil's {} MiB inline limit",
            MAX_INLINE_IMAGE_BYTES / (1024 * 1024)
        ));
    }
    let bytes =
        fs::read(&resolved).map_err(|error| format!("failed to read bound @{path}: {error}"))?;
    let Some(media_type) = sniff_image_media_type(&bytes) else {
        return Ok(None);
    };
    Ok(Some(ImageInput {
        source: ImageSource::Base64 {
            media_type: media_type.to_string(),
            data: base64::engine::general_purpose::STANDARD.encode(bytes),
        },
        detail: ImageDetail::High,
    }))
}

fn sniff_image_media_type(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

fn expand_mentions_with_skill_dirs(
    input: &str,
    bindings: &MentionBindings,
    cwd: &Path,
    workspace_roots: &[PathBuf],
    mcp_registry: &deepanvil_mcp::McpRegistry,
    deepanvil_home: Option<&Path>,
    agents_home: Option<&Path>,
) -> Result<String, String> {
    let valid_bindings = bindings.bindings().iter().filter(|binding| {
        binding.end <= input.len()
            && input.is_char_boundary(binding.start)
            && input.is_char_boundary(binding.end)
            && input[binding.start..binding.end] == binding.visible
    });
    let mut blocks = Vec::new();
    let mut seen_targets = std::collections::HashSet::new();
    for binding in valid_bindings {
        if seen_targets.insert(binding.target.stable_id()) {
            blocks.push(expand_bound_target(
                &binding.target,
                cwd,
                workspace_roots,
                mcp_registry,
                deepanvil_home,
                agents_home,
            )?);
        }
    }
    append_mention_blocks(input, blocks)
}

fn append_mention_blocks(input: &str, blocks: Vec<String>) -> Result<String, String> {
    if blocks.is_empty() {
        return Ok(input.to_string());
    }
    Ok(format!("{}\n\n{}", input, blocks.join("\n\n")))
}

fn expand_bound_target(
    target: &MentionTarget,
    cwd: &Path,
    workspace_roots: &[PathBuf],
    mcp_registry: &deepanvil_mcp::McpRegistry,
    deepanvil_home: Option<&Path>,
    agents_home: Option<&Path>,
) -> Result<String, String> {
    match target {
        MentionTarget::File { root, path, kind } => {
            if *kind != MentionFileKind::File {
                return Err(format!("@{path} is a directory, not an attachable file"));
            }
            let root = root
                .canonicalize()
                .map_err(|error| format!("failed to resolve mention root: {error}"))?;
            let allowed = allowed_workspace_roots(cwd, workspace_roots);
            if !allowed.contains(&root) {
                return Err(format!(
                    "bound mention root {} is outside the active workspaces",
                    root.display()
                ));
            }
            let resolved = root
                .join(path)
                .canonicalize()
                .map_err(|error| format!("failed to resolve bound @{path}: {error}"))?;
            if !resolved.starts_with(&root) || !resolved.is_file() {
                return Err(format!("bound @{path} is not a file inside its workspace"));
            }
            file_block(path, &resolved, path, Some(&root))
        }
        MentionTarget::Skill { id, path } => {
            let path = path.canonicalize().unwrap_or_else(|_| path.clone());
            let mut selected = None;
            for root in allowed_workspace_roots(cwd, workspace_roots) {
                if let Ok(skills) = deepanvil_tools::skills::discover(&root, deepanvil_home, agents_home)
                    && let Some(skill) = skills.into_iter().find(|skill| {
                        skill.id == *id
                            && skill.path.canonicalize().unwrap_or(skill.path.clone()) == path
                    })
                {
                    selected = Some(skill);
                    break;
                }
            }
            let skill =
                selected.ok_or_else(|| format!("bound skill is no longer available: {id}"))?;
            deepanvil_tools::skills::format_skills_prompt_block(&[skill])
                .ok_or_else(|| format!("bound skill is empty: {id}"))
        }
        MentionTarget::Plugin {
            name,
            manifest_path,
        } => {
            let manifest_path = manifest_path
                .canonicalize()
                .unwrap_or_else(|_| manifest_path.clone());
            if !plugin_manifest_allowed(&manifest_path, cwd, workspace_roots) {
                return Err(format!(
                    "bound plugin manifest is outside configured plugin roots: {}",
                    manifest_path.display()
                ));
            }
            let content = deepanvil_tools::file_admission::read_text_file_with_limit(
                &manifest_path,
                MAX_PLUGIN_MANIFEST_BYTES,
                || false,
            )
            .map_err(|error| {
                format!(
                    "failed to read bound plugin manifest {}: {error}",
                    manifest_path.display()
                )
            })?;
            let manifest: serde_json::Value = serde_json::from_str(&content).map_err(|error| {
                format!(
                    "invalid bound plugin manifest {}: {error}",
                    manifest_path.display()
                )
            })?;
            if manifest.get("name").and_then(serde_json::Value::as_str) != Some(name.as_str()) {
                return Err(format!("bound plugin identity changed: {name}"));
            }
            let rendered = serde_json::to_string_pretty(&manifest)
                .map_err(|error| format!("failed to render plugin manifest: {error}"))?;
            let (rendered, truncated) = truncate_content(&rendered);
            Ok(format!(
                "<plugin name=\"{}\" manifest=\"{}\">\n{}{}\n</plugin>",
                escape_attr(name),
                escape_attr(&manifest_path.display().to_string()),
                rendered,
                if truncated {
                    "\n[... truncated ...]"
                } else {
                    ""
                }
            ))
        }
        MentionTarget::Resource { server, uri } => {
            let resource = mcp_registry.read_resource(server, uri)?;
            let rendered = serde_json::to_string_pretty(&resource)
                .map_err(|error| format!("failed to render MCP resource {uri}: {error}"))?;
            let (rendered, truncated) = truncate_content(&rendered);
            // Marked as `read_mcp_resource` marks it, so the turn counts the
            // read and the body cannot close the block it sits in.
            let source = deepanvil_core::external_content::ExternalSource::new(
                RESOURCE_READ_TOOL,
                Some(&format!("{uri} from MCP server {server}")),
            );
            Ok(format!(
                "<mcp_resource server=\"{}\" uri=\"{}\">\n{}{}\n</mcp_resource>",
                escape_attr(server),
                escape_attr(uri),
                deepanvil_core::external_content::mark(&source, rendered),
                if truncated {
                    "\n[... truncated ...]"
                } else {
                    ""
                }
            ))
        }
        MentionTarget::ResourceTemplate {
            server,
            uri_template,
        } => {
            let templates = mcp_registry
                .list_resource_templates(Some(server))
                .map_err(|error| {
                    format!(
                        "failed to revalidate bound MCP resource template {server} {uri_template}: {error}"
                    )
                })?;
            if !templates
                .iter()
                .any(|template| template.uri_template == *uri_template)
            {
                return Err(format!(
                    "bound MCP resource template is no longer available: {server} {uri_template}"
                ));
            }
            Ok(format!(
                "<mcp_resource_template server=\"{}\" uri_template=\"{}\" />",
                escape_attr(server),
                escape_attr(uri_template)
            ))
        }
