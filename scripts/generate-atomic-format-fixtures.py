#!/usr/bin/env python3
"""Derive synthetic header-v8/inode-v13 wire fixtures from independent old fixtures.

These are serialization test vectors, not encrypted volumes or a migration tool.
The envelopes retain their fields; the body removes its zero-valued lease option.
No Rust serializer is used. Old fixtures remain to exercise explicit rejection.
"""
from pathlib import Path

fixtures = Path(__file__).resolve().parents[1]/'tests/fixtures'
for old, new in [('header-v4', 'header-v8'), ('header-config-v4', 'header-config-v8'),
                 ('inode-inline-v11', 'inode-inline-v13'),
                 ('inode-chunks-v11', 'inode-chunks-v13'),
                 ('inode-object-v11', 'inode-object-v13')]:
    encoded = bytearray.fromhex((fixtures/(old+'.hex')).read_text())
    encoded[8:10] = (8 if old.startswith('header') else 13).to_bytes(2, 'little')
    if old.startswith('inode-') and 'object' not in old:
        # Final fields of these synthetic bodies: lease=None, deleted=false,
        # nlink=1, mutations=[], extensions=[]. Remove only the lease byte.
        assert encoded[-5:] == bytes([0, 0, 1, 0, 0])
        del encoded[-5]
        encoded[12:16] = (len(encoded)-16).to_bytes(4, 'little')
    (fixtures/(new+'.hex')).write_text(encoded.hex(' ')+'\n')
