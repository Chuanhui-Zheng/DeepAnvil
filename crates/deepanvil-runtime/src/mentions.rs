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
