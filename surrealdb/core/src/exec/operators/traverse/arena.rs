//! Paths as a parent-pointer tree.
//!
//! Every path a traversal holds is a slot naming its last node and the slot of the path it
//! extends. Extending a path is one push, and paths that branch from the same prefix share it.
//! A path is turned into an array of nodes only when a strategy returns it.
//!
//! ```text
//! slot  node            parent
//! 0     planet:earth    -        the root: the start, whether or not paths include it
//! 1     country:us      0
//! 2     country:canada  0
//! 3     state:texas     1        [planet:earth, country:us, state:texas]
//! ```

use crate::val::Value;

/// A slot of a [`PathArena`]: the path that ends at it.
pub(crate) type PathRef = u32;

#[derive(Default)]
pub(crate) struct PathArena {
	nodes: Vec<Value>,
	parents: Vec<Option<PathRef>>,
}

impl PathArena {
	/// The root path: `start` alone.
	pub(crate) fn root(&mut self, start: Value) -> PathRef {
		self.push(start, None)
	}

	/// The path `from` extended by `node`.
	pub(crate) fn extend(&mut self, from: PathRef, node: Value) -> PathRef {
		self.push(node, Some(from))
	}

	fn push(&mut self, node: Value, parent: Option<PathRef>) -> PathRef {
		let slot = self.nodes.len() as PathRef;
		self.nodes.push(node);
		self.parents.push(parent);
		slot
	}

	/// The last node of `path`.
	pub(crate) fn node(&self, path: PathRef) -> &Value {
		&self.nodes[path as usize]
	}

	/// The nodes of `path` from the root on, the root itself only when `inclusive`.
	pub(crate) fn materialise(&self, path: PathRef, inclusive: bool) -> Vec<Value> {
		let mut out: Vec<Value> = self.ancestry(path).map(|slot| self.node(slot).clone()).collect();
		if !inclusive {
			out.pop();
		}
		out.reverse();
		out
	}

	/// Whether `path` holds `node`, the root included.
	pub(crate) fn contains(&self, path: PathRef, node: &Value) -> bool {
		self.ancestry(path).any(|slot| self.node(slot) == node)
	}

	/// The root of `path`.
	pub(crate) fn root_of(&self, path: PathRef) -> PathRef {
		self.ancestry(path).last().unwrap_or(path)
	}

	/// The slots of `path` from its last node back to the root.
	fn ancestry(&self, path: PathRef) -> impl Iterator<Item = PathRef> + '_ {
		std::iter::successors(Some(path), |slot| self.parents[*slot as usize])
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn rid(id: i64) -> Value {
		Value::RecordId(crate::val::RecordId::new(crate::val::TableName::from("n"), id))
	}

	#[test]
	fn a_path_is_its_nodes_from_the_root_with_the_root_only_when_inclusive() {
		let mut arena = PathArena::default();
		let root = arena.root(rid(0));
		let a = arena.extend(root, rid(1));
		let b = arena.extend(a, rid(2));
		assert_eq!(arena.materialise(b, true), vec![rid(0), rid(1), rid(2)]);
		assert_eq!(arena.materialise(b, false), vec![rid(1), rid(2)]);
		assert_eq!(arena.materialise(root, false), Vec::<Value>::new());
	}

	#[test]
	fn branches_share_their_prefix() {
		let mut arena = PathArena::default();
		let root = arena.root(rid(0));
		let a = arena.extend(root, rid(1));
		let left = arena.extend(a, rid(2));
		let right = arena.extend(a, rid(3));
		assert_eq!(arena.materialise(left, true), vec![rid(0), rid(1), rid(2)]);
		assert_eq!(arena.materialise(right, true), vec![rid(0), rid(1), rid(3)]);
		assert!(arena.contains(right, &rid(1)));
		assert!(!arena.contains(right, &rid(2)));
		assert_eq!(arena.root_of(right), root);
	}
}
