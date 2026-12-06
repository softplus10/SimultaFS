#!/usr/bin/env python3
"""Bounded protocol model, independent of the production volume implementation.

Historical design model predating header v5; not a current namespace regression.
Models linearizable per-inode reads/CAS and durable immutable revisions/pages.
It checks protocol races, not S3 transport, cryptography, or the full file merger.
Run with Python's standard library; no volume or credentials are used.
"""
from dataclasses import dataclass, replace
import unittest


class Conflict(Exception):
    pass


@dataclass(frozen=True)
class Revision:
    inode: int
    generation: int
    parent: int | None
    data: tuple[int, ...] = (0, 0)
    written: tuple[int, ...] = (0, 0)
    eof_generation: int = 0
    children: tuple[int, ...] = ()
    pages: frozenset[int] = frozenset()


class Store:
    def __init__(self):
        self.next_id = 1  # Unique IDs stand in for random revision UUIDs.
        self.revisions = {}
        self.heads = {}
        self.pages = set()
        self.catalog_version = 0
        self.snapshots = {}
        self.history = []
        for inode in (0, 1, 2):
            self.heads[inode] = self.stage(Revision(
                inode=inode, generation=0, parent=None,
                children=(1, 2) if inode == 0 else (),
            ))
        self.history.append(self.heads.copy())

    def stage(self, revision):
        identity = self.next_id
        self.next_id += 1
        self.revisions[identity] = revision
        self.pages.update(revision.pages)
        return identity

    def cas(self, inode, expected, candidate):
        if self.heads[inode] != expected:
            return False
        revision = self.revisions[candidate]
        assert revision.inode == inode
        assert revision.parent == expected
        assert revision.generation == self.revisions[expected].generation + 1
        assert revision.pages <= self.pages
        self.heads[inode] = candidate
        self.history.append(self.heads.copy())
        return True

    def prepare(self, base_id, edit, latest_id=None):
        """Small byte/EOF model of the existing disjoint/overlap/append policy."""
        base = self.revisions[base_id]
        parent = base_id if latest_id is None else latest_id
        latest = self.revisions[parent]
        assert base.inode == latest.inode
        kind, position, value = edit
        generation = latest.generation + 1
        data, written = list(latest.data), list(latest.written)
        eof = latest.eof_generation
        if kind == "append":
            if eof > base.generation:
                raise Conflict("competing EOF change")
            data.append(value)
            written.append(generation)
            eof = generation
        else:
            if position >= len(data) or written[position] > base.generation:
                raise Conflict("overlapping write")
            data[position] = value
            written[position] = generation
        return self.stage(replace(
            latest, parent=parent, generation=generation,
            data=tuple(data), written=tuple(written), eof_generation=eof,
        ))

    def write(self, inode, position, value):
        expected = self.heads[inode]
        candidate = self.prepare(expected, ("write", position, value))
        assert self.cas(inode, expected, candidate)

    def topology(self, children):
        expected = self.heads[0]
        old = self.revisions[expected]
        candidate = self.stage(replace(
            old, parent=expected, generation=old.generation + 1,
            children=children,
        ))
        assert self.cas(0, expected, candidate)

    def validate(self, captured):
        # An implementation performs these reads individually, as modeled below.
        return all(self.heads[inode] == ref for inode, ref in captured.items())

    def references(self, manifest):
        pending, seen, references = [0], set(), set()
        while pending:
            inode = pending.pop()
            if inode in seen:
                continue
            seen.add(inode)
            revision = self.revisions.get(manifest.get(inode))
            if revision is None or revision.inode != inode or not revision.pages <= self.pages:
                return None
            references.add(manifest[inode])
            pending.extend(revision.children)
        return references

    def readable(self, manifest):
        return self.references(manifest) is not None

    def publish_snapshot(self, expected_catalog, name, manifest):
        if self.catalog_version != expected_catalog or name in self.snapshots:
            return False
        assert self.readable(manifest)
        self.snapshots[name] = manifest.copy()
        self.catalog_version += 1
        return True

    def gc(self):
        # Offline only. Parent is optional lineage, not an owning retention edge.
        live = self.references(self.heads)
        assert live is not None
        for manifest in self.snapshots.values():
            references = self.references(manifest)
            assert references is not None
            live.update(references)
        self.revisions = {ref: rev for ref, rev in self.revisions.items() if ref in live}
        self.pages = set().union(*(rev.pages for rev in self.revisions.values()))


def interleavings(*streams):
    """Enumerate every order-preserving interleaving of the supplied actors."""
    if not any(streams):
        yield ()
        return
    for index, stream in enumerate(streams):
        if stream:
            remaining = list(streams)
            remaining[index] = stream[1:]
            for suffix in interleavings(*remaining):
                yield (stream[0],) + suffix


class InodeVersioningModel(unittest.TestCase):
    def test_different_inodes_have_no_common_cas_target(self):
        store = Store()
        a, b = store.heads[1], store.heads[2]
        ca = store.prepare(a, ("write", 0, 1))
        cb = store.prepare(b, ("write", 0, 2))
        self.assertTrue(store.cas(1, a, ca))
        self.assertTrue(store.cas(2, b, cb))
        self.assertEqual(store.catalog_version, 0)

    def test_same_inode_disjoint_cas_loser_rebases_onto_winning_revision(self):
        for first, second in ((0, 1), (1, 0)):
            store = Store()
            base = store.heads[1]
            a = store.prepare(base, ("write", first, 7))
            b = store.prepare(base, ("write", second, 9))
            self.assertEqual(store.revisions[a].generation, store.revisions[b].generation)
            self.assertNotEqual(a, b)
            self.assertTrue(store.cas(1, base, a))
            self.assertFalse(store.cas(1, base, b))
            merged = store.prepare(base, ("write", second, 9), store.heads[1])
            self.assertEqual(store.revisions[merged].parent, a)
            self.assertTrue(store.cas(1, a, merged))
            self.assertEqual(store.revisions[merged].data[first], 7)
            self.assertEqual(store.revisions[merged].data[second], 9)

    def test_equal_byte_and_aba_changes_are_conflicts(self):
        for values in ((0,), (1, 0)):
            store = Store()
            base = store.heads[1]
            for value in values:
                store.write(1, 0, value)
            with self.assertRaises(Conflict):
                store.prepare(base, ("write", 0, 3), store.heads[1])

    def test_append_first_cas_wins_but_disjoint_overwrite_can_merge(self):
        store = Store()
        base = store.heads[1]
        append = store.prepare(base, ("append", 0, 7))
        self.assertTrue(store.cas(1, base, append))
        with self.assertRaises(Conflict):
            store.prepare(base, ("append", 0, 8), store.heads[1])
        merged = store.prepare(base, ("write", 0, 9), store.heads[1])
        self.assertTrue(store.cas(1, append, merged))
        self.assertEqual(store.revisions[merged].data, (9, 0, 7))

    def test_uploaded_orphan_is_never_selected_as_a_committed_version(self):
        store = Store()
        base = store.heads[1]
        orphan = store.prepare(base, ("write", 0, 99))
        snapshot = store.heads.copy()
        self.assertTrue(store.publish_snapshot(0, "saved", snapshot))
        self.assertNotIn(orphan, store.snapshots["saved"].values())
        store.gc()
        self.assertNotIn(orphan, store.revisions)

    def test_single_collection_can_capture_a_state_that_never_existed(self):
        store = Store()
        captured = {0: store.heads[0], 1: store.heads[1]}
        store.write(1, 0, 1)
        store.write(2, 0, 1)
        captured[2] = store.heads[2]
        self.assertNotIn(captured, store.history)
        self.assertFalse(store.validate(captured))

    def test_double_collection_accepts_only_a_common_cut_for_all_schedules(self):
        reader = tuple((phase, inode) for phase in ("capture", "validate") for inode in (0, 1, 2))
        # Two writer actors, including topology changes and repeated/equal-byte writes.
        writer_a = (("write-a", 1), ("write-b", 2), ("unlink", 0))
        writer_b = (("write-c", 1), ("hardlink", 0))
        accepted = rejected = 0
        for schedule in interleavings(reader, writer_a, writer_b):
            store = Store()
            captured, cut, valid = {}, None, True
            for phase, inode in schedule:
                if phase == "capture":
                    captured[inode] = store.heads[inode]
                    if inode == 2:
                        cut = store.heads.copy()
                elif phase == "validate":
                    valid &= store.heads[inode] == captured[inode]
                elif phase == "unlink":
                    store.topology((1,))
                elif phase == "hardlink":
                    store.topology((1, 1, 2))
                else:
                    store.write(inode, 0, 1)
            if valid:
                accepted += 1
                self.assertEqual(captured, cut, schedule)
                self.assertTrue(store.publish_snapshot(0, "saved", captured))
                self.assertTrue(store.readable(store.snapshots["saved"]))
            else:
                rejected += 1
        self.assertGreater(accepted, 0)
        self.assertGreater(rejected, 0)
        print(f"  Exhaustive schedules: {accepted + rejected}; accepted={accepted}, retry={rejected}")

    def test_comparing_values_instead_of_revision_tokens_misses_aba(self):
        store = Store()
        captured = {0: store.heads[0], 1: store.heads[1]}
        store.write(1, 0, 1)
        store.write(2, 0, 1)
        captured[2] = store.heads[2]
        store.write(2, 0, 0)
        store.write(1, 0, 0)
        self.assertEqual(store.revisions[store.heads[1]].data, store.revisions[captured[1]].data)
        store.write(1, 0, 1)
        store.write(2, 0, 1)
        self.assertEqual(store.revisions[store.heads[2]].data, store.revisions[captured[2]].data)
        self.assertNotIn(captured, store.history)
        values = tuple(store.revisions[captured[i]].data for i in (1, 2))
        historical_values = [
            tuple(store.revisions[heads[i]].data for i in (1, 2))
            for heads in store.history
        ]
        self.assertNotIn(values, historical_values)
        self.assertFalse(store.validate(captured))

    def test_snapshot_map_never_falls_back_to_a_live_head_for_missing_children(self):
        store = Store()
        incomplete = {0: store.heads[0], 1: store.heads[1]}
        self.assertFalse(store.readable(incomplete))

    def test_missing_revision_dependencies_cannot_be_published_by_head_cas(self):
        store = Store()
        base = store.heads[1]
        candidate = store.stage(replace(
            store.revisions[base], parent=base, generation=1, pages=frozenset({10}),
        ))
        store.pages.remove(10)  # Failed/missing dependency upload.
        with self.assertRaises(AssertionError):
            store.cas(1, base, candidate)
        self.assertEqual(store.heads[1], base)

    def test_old_metadata_pages_must_survive_while_a_snapshot_references_them(self):
        store = Store()
        base = store.heads[1]
        first = store.stage(replace(store.revisions[base], parent=base, generation=1, pages=frozenset({10})))
        self.assertTrue(store.cas(1, base, first))
        captured = store.heads.copy()
        self.assertTrue(store.publish_snapshot(0, "saved", captured))
        second = store.stage(replace(store.revisions[first], parent=first, generation=2, pages=frozenset({20})))
        self.assertTrue(store.cas(1, first, second))
        # Reproduce current runtime page retirement: preserving the inode is insufficient.
        store.pages.remove(10)
        self.assertFalse(store.readable(captured))
        store.pages.add(10)
        store.gc()
        self.assertTrue(store.readable(captured))
        self.assertIn(10, store.pages)
        del store.snapshots["saved"]
        store.gc()
        self.assertNotIn(10, store.pages)
        self.assertNotIn(first, store.revisions)

    def test_catalog_cas_retries_merge_snapshot_names_without_touching_inode_heads(self):
        store = Store()
        first = store.heads.copy()
        store.write(1, 0, 1)
        second = store.heads.copy()
        self.assertTrue(store.publish_snapshot(0, "a", first))
        self.assertFalse(store.publish_snapshot(0, "b", second))
        heads = store.heads.copy()
        self.assertTrue(store.publish_snapshot(store.catalog_version, "b", second))
        self.assertFalse(store.publish_snapshot(store.catalog_version, "a", second))
        self.assertEqual(store.heads, heads)
        self.assertEqual(set(store.snapshots), {"a", "b"})

    def test_lost_cas_ack_does_not_make_an_uploaded_candidate_proof_of_commit(self):
        store = Store()
        base = store.heads[1]
        a = store.prepare(base, ("write", 0, 7))
        b = store.prepare(base, ("write", 1, 8))
        self.assertTrue(store.cas(1, base, a))  # Response lost.
        self.assertFalse(store.cas(1, base, b))
        next_id = store.prepare(base, ("write", 1, 8), a)
        self.assertTrue(store.cas(1, a, next_id))
        # Head no longer equals a; retained authoritative ancestry can confirm it.
        self.assertNotEqual(store.heads[1], a)
        self.assertEqual(store.revisions[store.heads[1]].parent, a)
        self.assertIn(b, store.revisions)  # Presence alone cannot confirm b.
        self.assertNotIn(b, (store.heads[1], store.revisions[store.heads[1]].parent))


if __name__ == "__main__":
    unittest.main(verbosity=2)
