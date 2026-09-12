use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};

use toml_edit::{
    Array, ArrayOfTables, DocumentMut, InlineTable, Item, RawString, Table, TableLike, Value,
};

use crate::approval_rules::{PermissionRules, canonical_rule_tool};
use crate::config::error_text::{data_error_text, syntax_error_text};
use crate::config::file::USER_CONFIG_FILE;
use crate::config::toml_text::crlf_to_lf;
#[cfg(test)]
use crate::mcp_types::McpTransportKind;
use crate::mcp_types::{McpServerConfig, McpToolLoading, canonical_mcp_name};

/// Parse the user-owned config file under `dir`, hand the document to `edit`
/// for in-place mutation, and atomically write the result back, preserving
/// every untouched key, comment, and formatting choice. A missing file
/// starts from an empty document. An existing file that cannot be parsed is
/// rejected instead of overwritten, so a broken hand-written config is never
/// silently destroyed. When `edit` returns an error, nothing is written.
///
/// The edit holds an exclusive lock on `config.toml.lock`, beside the file,
/// from the read to the write. The file is replaced whole, so two edits that
/// overlap, in this process or in another (`deepanvil mcp add` while the TUI saves
/// an "always allow" rule), would both start from the same text, and the
/// later write would erase the earlier change. The lock does not nest:
/// `edit` must not call another editing helper, which would wait for it
/// forever. Readers take no lock, since the file is only ever replaced
/// whole.
pub(crate) fn edit_user_config_in(
    dir: &Path,
    edit: impl FnOnce(&mut DocumentMut) -> io::Result<()>,
) -> io::Result<PathBuf> {
    let path = user_config_path_in(dir);
    std::fs::create_dir_all(dir)?;
    let lock_path = user_config_lock_path_in(dir);
    let _lock = deepanvil_platform::fs::ExclusiveFileLock::acquire(&lock_path)
        .map_err(|error| io::Error::other(format!("locking {}: {error}", lock_path.display())))?;
    let mut document = read_document(&path)?;
    edit(&mut document)?;
    deepanvil_platform::fs::atomic_write(
        &path,
        document.to_string().as_bytes(),
        deepanvil_platform::fs::AtomicWritePolicy::NoFollow,
    )
    .map_err(|error| io::Error::other(format!("replacing {}: {error}", path.display())))?;
    Ok(path)
}

fn user_config_path_in(dir: &Path) -> PathBuf {
    dir.join(USER_CONFIG_FILE)
}

/// The file whose lock serializes every edit of the config file under `dir`.
fn user_config_lock_path_in(dir: &Path) -> PathBuf {
    dir.join(format!("{USER_CONFIG_FILE}.lock"))
}

/// Read and parse the config file at `path`, starting from an empty
/// document when it does not exist. An existing file that cannot be parsed
/// is rejected with the same wording `persist_user_model_settings` uses, so
/// every caller in this module reports config corruption consistently.
fn read_document(path: &Path) -> io::Result<DocumentMut> {
    match read_config_text(path)? {
        Some(content) => content.parse::<DocumentMut>().map_err(|error| {
            unparsable_config_error(
                path,
                &syntax_error_text(error.message(), error.span(), &content),
            )
        }),
        None => Ok(DocumentMut::new()),
    }
}

/// The text of the config file at `path`, or `None` when it does not exist.
fn read_config_text(path: &Path) -> io::Result<Option<String>> {
    match std::fs::read_to_string(path) {
        Ok(content) => Ok(Some(content)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// `what` is where and what the syntax error is, as `syntax_error_text` says
/// it: the config is never quoted, since it can hold secrets.
fn unparsable_config_error(path: &Path, what: &str) -> io::Error {
    io::Error::other(format!(
        "{}: existing config cannot be parsed; fix or remove it before persisting settings ({what})",
        path.display()
    ))
}

/// Validate an MCP server name: letters, digits, `-`, and `_`, without a
/// double underscore (`__`), which is reserved to separate the server and
/// tool segments of a tool's runtime name (`mcp__<server>__<tool>`), and
/// with a letter or a digit, so the canonical name its tools are named with
/// is not empty.
pub fn validate_mcp_server_name(name: &str) -> Result<(), String> {
    let is_valid = !name.is_empty()
        && name.chars().all(|character| {
            character.is_ascii_alphanumeric() || character == '-' || character == '_'
        })
        && !name.contains("__");
    if !is_valid {
        return Err(format!(
            "invalid MCP server name '{name}': use letters, digits, '-' and '_', without '__'"
        ));
    }
    if canonical_mcp_name(name).is_empty() {
        return Err(format!(
            "invalid MCP server name '{name}': it needs a letter or a digit"
        ));
    }
    Ok(())
}

/// Add `server` to the user-owned config's `mcp_servers`.
pub fn add_user_mcp_server(server: &McpServerConfig) -> io::Result<PathBuf> {
    let dir = resolve_config_dir()?;
    add_user_mcp_server_in(&dir, server)
}

/// Add `server` to the `mcp_servers` of the config file under `dir`, in the
/// form the file already writes them: an inline array stays an inline
/// array, and a file without the key gets `[[mcp_servers]]` tables. Only
/// non-empty/non-default fields are written; `env` and `headers` are written
/// as inline tables. A server whose name is taken, or has the canonical form
/// of a name that is (`GitHub` and `github`, `my-server` and `my_server`), is
/// refused: DeepAnvil would give both servers' tools the same names and connect
/// only one of them.
pub fn add_user_mcp_server_in(dir: &Path, server: &McpServerConfig) -> io::Result<PathBuf> {
    add_user_mcp_server_with_command(dir, server, crate::brand::launched_command_name())
}

fn add_user_mcp_server_with_command(
    dir: &Path,
    server: &McpServerConfig,
    command: &str,
) -> io::Result<PathBuf> {
    validate_mcp_server_name(&server.name).map_err(io::Error::other)?;
    let path = user_config_path_in(dir);
    let canonical = canonical_mcp_name(&server.name);
    edit_user_config_in(dir, |document| {
        let mut servers = mcp_servers_mut(document, &path)?;
        let names = servers.names();
        if names.contains(&server.name.as_str()) {
            return Err(io::Error::other(format!(
                "MCP server '{}' already exists in {}; remove it first with '{command} mcp remove {}'",
                server.name,
                path.display(),
                server.name
            )));
        }
        if let Some(existing) = names
            .iter()
            .find(|existing| canonical_mcp_name(existing) == canonical)
        {
            return Err(io::Error::other(format!(
                "MCP server name '{}' clashes with '{existing}' in {}: DeepAnvil names both servers' tools mcp__{canonical}__*; choose another name, or remove '{existing}' first with '{command} mcp remove {existing}'",
                server.name,
                path.display(),
            )));
        }
        servers.push(server_to_table(server)?);
        Ok(())
    })
}

/// Remove every `mcp_servers` entry named `name` from the user-owned
/// config.
pub fn remove_user_mcp_server(name: &str) -> io::Result<PathBuf> {
    let dir = resolve_config_dir()?;
    remove_user_mcp_server_in(&dir, name)
}

/// Remove every `mcp_servers` entry named `name` from the config file under
/// `dir`, whichever form the file writes them in.
pub fn remove_user_mcp_server_in(dir: &Path, name: &str) -> io::Result<PathBuf> {
    let path = user_config_path_in(dir);
    edit_user_config_in(dir, |document| {
        if mcp_servers_mut(document, &path)?.remove_where(|table| table_name(table) == Some(name))
            == 0
        {
            return Err(io::Error::other(format!(
                "no MCP server named '{name}' in {}",
                path.display()
            )));
        }
        Ok(())
    })
}

/// Enable or disable a server in the user-owned configuration.
pub fn set_user_mcp_server_disabled(name: &str, disabled: bool) -> io::Result<PathBuf> {
    set_user_mcp_server_disabled_in(&resolve_config_dir()?, name, disabled)
}

pub fn set_user_mcp_server_disabled_in(
    dir: &Path,
    name: &str,
    disabled: bool,
) -> io::Result<PathBuf> {
    set_mcp_server_field_in(dir, name, "disabled", toml_edit::value(disabled))
}

pub fn set_user_mcp_server_tool_loading_in(
    dir: &Path,
    name: &str,
    policy: McpToolLoading,
) -> io::Result<PathBuf> {
    let value = match policy {
        McpToolLoading::Eager => "eager",
        McpToolLoading::OnDemand => "on-demand",
    };
    set_mcp_server_field_in(dir, name, "tool_loading", toml_edit::value(value))
}

fn set_mcp_server_field_in(
    dir: &Path,
    name: &str,
    field: &str,
    value: Item,
) -> io::Result<PathBuf> {
    let path = user_config_path_in(dir);
    edit_user_config_in(dir, |document| {
        let mut servers = mcp_servers_mut(document, &path)?;
        let mut matches = servers
            .tables_mut()
            .into_iter()
            .filter(|table| table_name(*table) == Some(name));
        let Some(server) = matches.next() else {
            return Err(io::Error::other(format!(
                "no MCP server named '{name}' in {}",
                path.display()
            )));
        };
        if matches.next().is_some() {
            return Err(io::Error::other(format!(
                "more than one MCP server is named '{name}' in {}",
                path.display()
            )));
        }
        server.insert(field, value);
        Ok(())
    })
}

/// The `mcp_servers` entries of a user config: the servers the ones that
/// load are, and what is wrong with each of the others.
#[derive(Debug)]
pub struct UserMcpServers {
    /// The config file they were read from.
    pub path: PathBuf,
    /// Each entry that loads, in the order of the file.
    pub servers: Vec<McpServerConfig>,
    /// Each entry that does not, in the order of the file.
    pub invalid: Vec<InvalidMcpServerEntry>,
}

/// An `mcp_servers` entry that does not load as a server. One such entry
/// leaves the others usable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvalidMcpServerEntry {
    /// The entry's `name`, when it has one that reads as a name: a string,
    /// with no control characters.
    pub name: Option<String>,
    /// What is wrong, and with which entry, by its place among the entries
    /// (the first is 1) and its name: `<path>: invalid MCP server entry 2
    /// ('github'): invalid type in `env`, expected a map`. It shows nothing
    /// else the entry holds: `deepanvil mcp list` and `get` print it, and a value
    /// can be a secret.
    pub message: String,
}

/// List every `mcp_servers` entry in the user-owned config.
pub fn list_user_mcp_servers() -> io::Result<UserMcpServers> {
    let dir = resolve_config_dir()?;
    list_user_mcp_servers_in(&dir)
}

/// List every `mcp_servers` entry in the config file under `dir`. This never
/// writes: a missing file yields an empty list instead of creating one. An
/// entry that does not load is listed among the invalid ones, and the others
/// are read all the same; only a file that is not TOML, or an
/// `mcp_servers` that is not an array, is an error.
///
/// The runtime loads the file with serde, so each entry is read that way
/// too, as the `McpServerConfig` it loads as. However the entry is written,
/// as a table with sub-tables (`[mcp_servers.env]`) or dotted keys, or
/// inline, in `[[mcp_servers]]` tables or in an inline array, it reads back
/// the same.
pub fn list_user_mcp_servers_in(dir: &Path) -> io::Result<UserMcpServers> {
    let path = user_config_path_in(dir);
    let mut listed = UserMcpServers {
        path,
        servers: Vec::new(),
        invalid: Vec::new(),
    };
    let Some(content) = read_config_text(&listed.path)? else {
        return Ok(listed);
    };
    // The parser and the message get the same text (see `toml_text`).
    let content = crlf_to_lf(&content);
    let mut config: toml::Table = toml::from_str(&content).map_err(|error| {
        unparsable_config_error(
            &listed.path,
            &syntax_error_text(error.message(), error.span(), &content),
        )
    })?;
    let entries = match config.remove("mcp_servers") {
        None => Vec::new(),
        Some(toml::Value::Array(entries)) => entries,
        Some(_) => return Err(not_an_array_error(&listed.path, "mcp_servers")),
    };
    for (index, entry) in entries.into_iter().enumerate() {
        let name = entry
            .get("name")
            .and_then(toml::Value::as_str)
            .filter(|name| !name.chars().any(char::is_control))
            .map(str::to_string);
        match read_server_entry(entry) {
            Ok(server) => listed.servers.push(server),
            Err(reason) => {
                let entry = match &name {
                    Some(name) => format!("{} ('{name}')", index + 1),
                    None => (index + 1).to_string(),
                };
                let message = format!(
                    "{}: invalid MCP server entry {entry}: {reason}",
                    listed.path.display()
                );
                listed.invalid.push(InvalidMcpServerEntry { name, message });
            }
        }
    }
    Ok(listed)
}

/// One `mcp_servers` entry as the server it loads as. When it does not load,
/// the error says where in the entry and what was expected, and shows
/// nothing the entry holds.
fn read_server_entry(entry: toml::Value) -> Result<McpServerConfig, String> {
    match entry {
        toml::Value::Table(_) => entry.try_into().map_err(|error| data_error_text(&error)),
        other => Err(format!("expected a table, found {}", other.type_str())),
    }
}

/// Add an allow rule for `tool` to the user-owned config's
/// `permissions.rules`. Once loaded (the next session, or now, for a caller
/// that also grants it locally), it lets the matching tool call run without
/// asking.
pub fn add_user_allow_rule(tool: &str) -> io::Result<bool> {
    let dir = resolve_config_dir()?;
    add_user_allow_rule_in(&dir, tool)
}

/// Add an allow rule for `tool` to the `permissions.rules` of the config
/// file under `dir`, in the form the file already writes them: `rules` as
/// `[[permissions.rules]]` tables, or as an inline array, in a `[permissions]`
/// table or in an inline or dotted one. A file without rules gets
/// `[[permissions.rules]]` tables. The rule is written with no `pattern`, so
/// it covers every call of the tool. Returns `false` without writing when an
/// equivalent allow rule already exists, written either way (see
/// `is_equivalent_allow_rule`).
pub fn add_user_allow_rule_in(dir: &Path, tool: &str) -> io::Result<bool> {
    add_user_allow_rule_with_pattern_in(dir, tool, None)
}

/// Add an allow rule for `tool` on `pattern` to the user-owned config.
pub fn add_user_allow_rule_for_target(tool: &str, pattern: &str) -> io::Result<bool> {
    let dir = resolve_config_dir()?;
    add_user_allow_rule_for_target_in(&dir, tool, pattern)
}

/// Add a target-specific allow rule under `dir`, preserving the config's
/// rule format and comments as `add_user_allow_rule_in` does. Returns
/// `false` when an allow rule with the same tool and pattern already exists.
pub fn add_user_allow_rule_for_target_in(
    dir: &Path,
    tool: &str,
    pattern: &str,
) -> io::Result<bool> {
    add_user_allow_rule_with_pattern_in(dir, tool, Some(pattern))
}

fn add_user_allow_rule_with_pattern_in(
    dir: &Path,
    tool: &str,
    pattern: Option<&str>,
) -> io::Result<bool> {
    let path = user_config_path_in(dir);
    let mut appended = false;
    edit_user_config_in(dir, |document| {
        let mut rules = permission_rules_mut(document, &path)?;
        if rules
            .tables()
            .into_iter()
            .any(|table| is_equivalent_allow_rule(table, tool, pattern))
        {
            return Ok(());
        }
        let mut rule = Table::new();
        rule.insert("tool", toml_edit::value(tool));
        if let Some(pattern) = pattern {
            rule.insert("pattern", toml_edit::value(pattern));
        }
        rule.insert("decision", toml_edit::value("allow"));
        rules.push(rule);
        appended = true;
        Ok(())
    })?;
    Ok(appended)
}

/// Whether `table` is already an allow rule for every call of `tool`: the
/// shape `add_user_allow_rule_in` writes, without a `pattern`, or, for an
/// MCP tool or server, a hand-written `pattern = "*"`. An MCP call's target
/// is its tool name, which has no `/`, so `*` covers it; for a tool whose
/// target is a path, `*` stays within one directory and covers less. MCP
/// names are compared in canonical form, as rules match them. A target-specific
/// rule instead requires the same pattern, even if a broader rule exists.
fn is_equivalent_allow_rule(table: &dyn TableLike, tool: &str, pattern: Option<&str>) -> bool {
    let covers_requested_calls = match (pattern, table.get("pattern")) {
        (Some(pattern), Some(written)) => written.as_str() == Some(pattern),
        (Some(_), None) => false,
        (None, None) => true,
        (None, Some(pattern)) => tool.starts_with("mcp__") && pattern.as_str() == Some("*"),
    };
    table
        .get("tool")
        .and_then(Item::as_str)
        .is_some_and(|written| canonical_rule_tool(written) == canonical_rule_tool(tool))
        && table.get("decision").and_then(Item::as_str) == Some("allow")
        && covers_requested_calls
}

/// The permission rules of the user-owned config: its `permissions` table,
/// read on its own, so a value of the wrong type elsewhere in the file does
/// not keep them from being read here (a syntax error does). A session
/// loads the whole file instead: one that cannot, for a syntax error or a
/// value of the wrong type anywhere in it, starts with the defaults, and
/// none of these rules. A session's approvals follow the strictest of the
/// rules that match a call, so an allow rule saved there does not decide a
/// call one of the others asks about or denies.
pub fn user_permission_rules() -> io::Result<PermissionRules> {
    let dir = resolve_config_dir()?;
    user_permission_rules_in(&dir)
}

/// The permission rules of the config file under `dir`: none when there is
/// no file, and an error, which says where the file is wrong but never what
/// it holds, when it cannot be read.
pub fn user_permission_rules_in(dir: &Path) -> io::Result<PermissionRules> {
    #[derive(serde::Deserialize)]
    struct WithPermissions {
        #[serde(default)]
        permissions: PermissionRules,
    }

    let path = user_config_path_in(dir);
    let Some(content) = read_config_text(&path)? else {
        return Ok(PermissionRules::default());
    };
    // The parser and the message get the same text (see `toml_text`).
    let content = crlf_to_lf(&content);
    let unreadable = |what: String| {
        io::Error::other(format!(
            "{}: cannot read the config: {what}",
            path.display()
        ))
    };
    let table = content
        .parse::<toml::Table>()
        .map_err(|error| unreadable(syntax_error_text(error.message(), error.span(), &content)))?;
    toml::Value::Table(table)
        .try_into::<WithPermissions>()
        .map(|config| config.permissions)
        .map_err(|error| unreadable(data_error_text(&error)))
}

fn resolve_config_dir() -> io::Result<PathBuf> {
    super::file::config_dir()
        .ok_or_else(|| io::Error::other("could not resolve the DeepAnvil configuration directory"))
}

/// An array of tables in a document, in the form the file writes it: tables
/// (`[[mcp_servers]]`) or an inline array (`mcp_servers = [{ name = "a" }]`).
/// DeepAnvil loads both, so an edit handles both, and leaves the file in the form
/// it found.
enum TableArray<'a> {
    Tables(&'a mut ArrayOfTables),
    Inline(&'a mut Array),
}

impl TableArray<'_> {
    /// Every table in the array.
    fn tables(&self) -> Vec<&dyn TableLike> {
        match self {
            Self::Tables(tables) => tables.iter().map(|table| table as &dyn TableLike).collect(),
            Self::Inline(entries) => entries
                .iter()
                .filter_map(Value::as_inline_table)
                .map(|table| table as &dyn TableLike)
                .collect(),
        }
    }

    fn tables_mut(&mut self) -> Vec<&mut dyn TableLike> {
        match self {
            Self::Tables(tables) => tables
                .iter_mut()
                .map(|table| table as &mut dyn TableLike)
                .collect(),
            Self::Inline(entries) => entries
                .iter_mut()
                .filter_map(Value::as_inline_table_mut)
                .map(|table| table as &mut dyn TableLike)
                .collect(),
        }
    }

    /// The names of the tables that have one.
    fn names(&self) -> Vec<&str> {
        self.tables().into_iter().filter_map(table_name).collect()
    }

    /// Append `table`, as a table, or as an inline table in an inline array.
    fn push(&mut self, table: Table) {
        match self {
            Self::Tables(tables) => tables.push(table),
            Self::Inline(entries) => push_inline_entry(entries, table.into_inline_table()),
        }
    }

    /// Remove every table `is_match` accepts, and return how many there were.
    fn remove_where(&mut self, is_match: impl Fn(&dyn TableLike) -> bool) -> usize {
        match self {
            Self::Tables(tables) => {
                let before = tables.len();
                tables.retain(|table| !is_match(table));
                before - tables.len()
            }
            Self::Inline(entries) => {
                let mut removed = 0;
                loop {
                    let found = entries.iter().position(|entry| {
                        entry.as_inline_table().is_some_and(|table| is_match(table))
                    });
                    let Some(index) = found else {
                        return removed;
                    };
                    remove_inline_entry(entries, index);
                    removed += 1;
                }
            }
        }
    }
}

/// Borrow the array of tables in `item`, in whichever form it is written.
/// Errors when the item is some other TOML type instead of silently
/// discarding it, or an inline array with something else in it. `field`
/// names the item in the error.
fn table_array_in<'a>(item: &'a mut Item, path: &Path, field: &str) -> io::Result<TableArray<'a>> {
    match item {
        Item::ArrayOfTables(tables) => Ok(TableArray::Tables(tables)),
        Item::Value(Value::Array(entries)) if entries.iter().all(Value::is_inline_table) => {
            Ok(TableArray::Inline(entries))
        }
        _ => Err(not_an_array_error(path, field)),
    }
}

/// Borrow the document's `mcp_servers`, creating an empty array of tables
/// when the key is absent.
fn mcp_servers_mut<'a>(document: &'a mut DocumentMut, path: &Path) -> io::Result<TableArray<'a>> {
    let servers = document
        .entry("mcp_servers")
        .or_insert_with(|| Item::ArrayOfTables(ArrayOfTables::new()));
    table_array_in(servers, path, "mcp_servers")
}

/// Borrow the document's `permissions.rules`, creating the `permissions`
/// table and/or the `rules` array when either is absent. A new `rules` is
/// written as the table around it is: a value in an inline or a dotted
/// table, tables under a `[permissions]` header. Errors when an existing
/// value along that path is some other TOML type instead of silently
/// discarding it.
fn permission_rules_mut<'a>(
    document: &'a mut DocumentMut,
    path: &Path,
) -> io::Result<TableArray<'a>> {
    let permissions = document
        .entry("permissions")
        .or_insert_with(|| Item::Table(Table::new()));
    let written_as_values =
        permissions.is_inline_table() || permissions.as_table().is_some_and(Table::is_dotted);
    let permissions = permissions
        .as_table_like_mut()
        .ok_or_else(|| not_an_array_error(path, "permissions"))?;
    let rules = permissions.entry("rules").or_insert_with(|| {
        if written_as_values {
            Item::Value(Value::Array(Array::new()))
        } else {
            Item::ArrayOfTables(ArrayOfTables::new())
        }
    });
    table_array_in(rules, path, "permissions.rules")
}

/// The text before `entry` and the text after it: the whitespace and
/// comments `toml_edit` keeps with an entry.
fn entry_layout(entry: &Value) -> (String, String) {
    (
        decor_text(entry.decor().prefix()),
        decor_text(entry.decor().suffix()),
    )
}

fn decor_text(text: Option<&RawString>) -> String {
    text.and_then(RawString::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Append `entry` to an inline array. On one line it follows a comma and a
/// space, as `Array::push` writes it. In an array with an entry to a line, it
/// takes a line of its own, indented like the entry before it: after that
/// entry's comma and the comment at the end of its line, and in front of
/// whatever is left before the `]`, such as comments that belong to no entry.
/// In an empty array whose `]` is on a line of its own, it takes a line of its
/// own too, indented like the first comment in the array, or by two spaces.
///
/// `toml_edit` keeps the text after an entry's comma, up to the next entry,
/// with that next entry. After the last entry it is the array's trailing text,
/// or, when the array has no trailing comma, the last entry's suffix. The
/// comment at the end of the entry's line is the first line of it, so the
/// text is cut after that line: the line goes in front of the new entry, to
/// stay on the line of the entry it comments on, and the rest follows it.
fn push_inline_entry(entries: &mut Array, entry: InlineTable) {
    let mut entry = Value::from(entry);
    let (prefix, suffix) = entries.iter().last().map(entry_layout).unwrap_or_default();
    let trailing_comma = entries.trailing_comma();
    let tail = if trailing_comma || entries.is_empty() {
        decor_text(Some(entries.trailing()))
    } else {
        suffix.clone()
    };
    let indent = if entries.is_empty() {
        tail.split_once('\n')
            .map(|(_, rest)| comment_indent(rest).to_string())
    } else {
        prefix
            .rsplit_once('\n')
            .filter(|(_, indent)| indent.trim().is_empty())
            .map(|(_, indent)| indent.to_string())
    };
    let Some(indent) = indent else {
        return entries.push(entry);
    };
    let (new_prefix, new_tail) = match tail.split_once('\n') {
        Some((first, rest)) => (format!("{first}\n{indent}"), format!("\n{rest}")),
        None => (format!("\n{indent}"), tail),
    };
    // The tail goes in the array's trailing text when there is a comma after
    // the new entry, and in the new entry's suffix when there is none. With
    // a comma, the new entry also takes the whitespace between the last entry
    // and its comma, if that is all it holds.
    let (trailing, new_suffix) = if trailing_comma {
        (new_tail, suffix.trim().is_empty().then_some(suffix))
    } else {
        (String::new(), Some(new_tail))
    };
    entry.decor_mut().set_prefix(new_prefix);
    entries.set_trailing(trailing);
    if let Some(new_suffix) = new_suffix {
        entry.decor_mut().set_suffix(new_suffix);
        if let Some(last) = entries.iter_mut().last() {
            last.decor_mut().set_suffix("");
        }
    }
    entries.push_formatted(entry);
}

/// The indentation of the first line of `lines` when it is a comment, and two
/// spaces when it is not.
fn comment_indent(lines: &str) -> &str {
    let line = lines.lines().next().unwrap_or_default();
    let comment = line.trim_start();
    if comment.starts_with('#') {
        &line[..line.len() - comment.len()]
    } else {
        "  "
    }
}

/// Remove the entry at `index` from an inline array. An entry with a line of
/// its own takes its comments with it: the comment lines directly above it,
/// which a blank line ends, and the comment at the end of its line. The line
/// goes whole, and every other comment stays where it was, with the entry it
/// belongs to or, when it belongs to none, in the array. The last entry's line
/// may end at the `]` instead of a line break: when a comment stays in front
/// of it, the `]` goes on a line of its own after that comment.
///
/// As `push_inline_entry` explains, `toml_edit` keeps the comment at the end
/// of the line in the text that follows the entry's comma: in front of the
/// next entry, in the array's trailing text, or, when the array has no
/// trailing comma, in the removed entry's own suffix. What stays of the text
/// on either side of the entry is joined, and goes where the text after the
/// entry was: in front of the next entry, in the array's trailing text, or in
/// the suffix of the entry before, which is the last now.
///
/// Where the entry shares its line with another, or follows the `[`, no
/// comment is its own, and the old handling of whitespace stays: the entry
/// that becomes the first or the last keeps the layout the array had at its
/// start or its end, unless a comment is in the way. That also holds for a
/// last entry with the `]` glued to it when no comment stays in front of it:
/// the array stays as written, the `]` still glued.
fn remove_inline_entry(entries: &mut Array, index: usize) {
    let removed = entries.remove(index);
    let (prefix, suffix) = entry_layout(&removed);
    let after = match entries.get(index) {
        Some(next) => decor_text(next.decor().prefix()),
        None if entries.trailing_comma() => decor_text(Some(entries.trailing())),
        None => suffix.clone(),
    };
    let above = above_own_comments(&prefix);
    let rest = match after.split_once('\n') {
        Some((_, rest)) => Some(rest),
        // No line break follows the last entry when the `]` is glued to it.
        // What is in front of the entry's comments stays all the same if it
        // holds a comment: the one at the end of the line of the entry before,
        // or a note. Without one, there is nothing to keep, and the old
        // handling below leaves the array as written.
        None if entries.get(index).is_none()
            && above.is_some_and(|above| !above.trim().is_empty()) =>
        {
            Some("")
        }
        None => None,
    };
    if let Some((above, rest)) = above.zip(rest) {
        let kept = format!("{above}{rest}");
        if let Some(next) = entries.get_mut(index) {
            next.decor_mut().set_prefix(kept);
        } else if entries.is_empty() || entries.trailing_comma() {
            entries.set_trailing(kept);
        } else if let Some(last) = entries.iter_mut().last() {
            let before = decor_text(last.decor().suffix());
            last.decor_mut().set_suffix(before + &kept);
        }
        return;
    }
    if index == 0 {
        if let Some(first) = entries.get_mut(0)
            && prefix.trim().is_empty()
            && entry_layout(first).0.trim().is_empty()
        {
            first.decor_mut().set_prefix(prefix);
        }
    } else if index == entries.len()
        && let Some(last) = entries.get_mut(index - 1)
        && entry_layout(last).1.is_empty()
        && suffix.trim().is_empty()
    {
        last.decor_mut().set_suffix(suffix);
    }
}

/// The text in front of an entry, `before`, up to the end of the line before
/// the comment lines directly above the entry: those lines, and the entry's
/// own indentation, are cut off. `None` when the entry is on the same line as
/// what comes before it, so it has no line of its own. The first line of
/// `before` is never cut off: it is the rest of the line of the entry before,
/// and a comment there is that entry's.
fn above_own_comments(before: &str) -> Option<&str> {
    let (mut above, _indent) = before.rsplit_once('\n')?;
    while let Some((higher, line)) = above.rsplit_once('\n')
        && line.trim_start().starts_with('#')
    {
        above = higher;
    }
    Some(&before[..above.len() + 1])
}

fn not_an_array_error(path: &Path, field: &str) -> io::Error {
    io::Error::other(format!(
        "{field} in {} is not an array of tables; edit it by hand",
        path.display()
    ))
}

fn table_name(table: &dyn TableLike) -> Option<&str> {
    table.get("name").and_then(Item::as_str)
}

fn server_to_table(server: &McpServerConfig) -> io::Result<Table> {
    let invalid = || io::Error::other("MCP server settings cannot be written as TOML");
    let serialized = toml::to_string(server).map_err(|_| invalid())?;
    let mut table = serialized
        .parse::<DocumentMut>()
        .map_err(|_| invalid())?
        .into_table();
    if !server.disabled {
        table.remove("disabled");
    }
    if server.args.is_empty() {
        table.remove("args");
    }
    if server.capabilities == Default::default() {
        table.remove("capabilities");
    }
    for (key, values) in [("env", &server.env), ("headers", &server.headers)] {
        table.remove(key);
        if !values.is_empty() {
            table.insert(key, toml_edit::value(map_to_inline_table(values)));
        }
    }
    Ok(table)
}

fn map_to_inline_table(map: &HashMap<String, String>) -> InlineTable {
    let mut inline = InlineTable::new();
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    for key in keys {
        inline.insert(key.as_str(), map[key].as_str().into());
    }
    inline
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::approval_rules::PermissionRule;
    use crate::approval_types::Decision;

    #[test]
    fn adding_an_mcp_server_preserves_all_fields_in_both_layouts() {
        let fixture = McpServerConfig {
            name: "docs".into(),
            transport: McpTransportKind::Http,
            command: Some("notes-mcp".into()),
            args: vec!["--read-only".into()],
            url: Some("https://example.invalid/mcp".into()),
            env: HashMap::from([("FIXTURE".into(), "value".into())]),
            headers: HashMap::from([("X-Fixture".into(), "value".into())]),
            disabled: true,
            capabilities: crate::capability::CapabilitySet {
                network: true,
                ..Default::default()
            },
            startup_timeout_ms: Some(1_500),
            tool_timeout_ms: Some(2_500),
            tool_loading: McpToolLoading::OnDemand,
            bearer_token_env_var: Some("NOTES_TOKEN".into()),
            oauth_client_id: Some("notes-client".into()),
            oauth_callback_port: Some(12345),
            enabled_tools: Some(vec![]),
            disabled_tools: Some(vec!["write".into()]),
        };
        for initial in ["", "mcp_servers = []\n"] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(user_config_path_in(dir.path()), initial).unwrap();
