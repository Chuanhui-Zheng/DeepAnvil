//! Where a project keeps its DeepAnvil files: `.deepanvil/`.

use std::path::{Path, PathBuf};

use crate::brand::PROJECT_DIR_NAME;

pub const PROJECT_DIR_NAMES: [&str; 1] = [PROJECT_DIR_NAME];

/// The directory new project files go to: `.deepanvil/`.
pub fn project_state_dir(root: &Path) -> PathBuf {
    root.join(PROJECT_DIR_NAME)
}

/// The project directories that exist, highest precedence first.
pub fn project_state_dirs_for_read(root: &Path) -> Vec<PathBuf> {
    PROJECT_DIR_NAMES
        .into_iter()
        .map(|name| root.join(name))
        .filter(|dir| dir.is_dir())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_writes_go_to_deepanvil() {
        let root = tempfile::tempdir().unwrap();
        assert_eq!(project_state_dir(root.path()), root.path().join(".deepanvil"));
        std::fs::create_dir(root.path().join(".deepanvil")).unwrap();
        assert_eq!(project_state_dir(root.path()), root.path().join(".deepanvil"));
    }

    #[test]
    fn project_reads_list_the_existing_deepanvil_dir() {
        let root = tempfile::tempdir().unwrap();
        assert!(project_state_dirs_for_read(root.path()).is_empty());
        std::fs::create_dir(root.path().join(".deepanvil")).unwrap();
        assert_eq!(
            project_state_dirs_for_read(root.path()),
            vec![root.path().join(".deepanvil")]
        );
    }
}
