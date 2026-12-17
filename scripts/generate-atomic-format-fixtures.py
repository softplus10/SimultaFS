#!/usr/bin/env python3
"""Derive synthetic header-v17/inode-v16 serialization fixtures independently.

These are serialization test vectors, not encrypted volumes or a migration tool.
The plaintext fixtures track schema changes to the header and inode.
No Rust serializer is used. Old fixtures remain to exercise explicit rejection.
"""
from pathlib import Path

fixtures = Path(__file__).resolve().parents[1]/'tests/fixtures'
for old, new in [('header-v4', 'header-v9'), ('header-config-v4', 'header-config-v9'),
                 ('inode-inline-v11', 'inode-inline-v13'),
                 ('inode-chunks-v11', 'inode-chunks-v13'),
                 ('inode-object-v11', 'inode-object-v13')]:
    encoded = bytearray.fromhex((fixtures/(old+'.hex')).read_text())
    encoded[8:10] = (9 if old.startswith('header') else 13).to_bytes(2, 'little')
    if old.startswith('inode-') and 'object' not in old:
        # Final fields of these synthetic bodies: lease=None, deleted=false,
        # nlink=1, mutations=[], extensions=[]. Remove only the lease byte.
        assert encoded[-5:] == bytes([0, 0, 1, 0, 0])
        del encoded[-5]
        encoded[12:16] = (len(encoded)-16).to_bytes(4, 'little')
    (fixtures/(new+'.hex')).write_text(encoded.hex(' ')+'\n')

for old, new, version in [('header-v9', 'header-v10', 10),
                          ('header-config-v9', 'header-config-v10', 10),
                          ('inode-inline-v13', 'inode-inline-v14', 14),
                          ('inode-object-v13', 'inode-object-v14', 14),
                          ('inode-chunks-v13', 'inode-chunks-v14', 14)]:
    encoded = bytearray.fromhex((fixtures/(old+'.hex')).read_text())
    encoded[8:10] = version.to_bytes(2, 'little')
    if old == 'inode-chunks-v13':
        context = bytes([8])*16 + bytes([9])*32
        assert encoded.count(context) == 2
        encoded = encoded.replace(context, context + bytes(17))  # zero owner + birth=0
        encoded[12:16] = (len(encoded)-16).to_bytes(4, 'little')
    (fixtures/(new+'.hex')).write_text(encoded.hex(' ')+'\n')

# Shared-tree clients require the larger canonical embedding bound.
for old, new in [('header-v10', 'header-v11'),
                 ('header-config-v10', 'header-config-v11')]:
    encoded = bytearray.fromhex((fixtures/(old+'.hex')).read_text())
    encoded[8:10] = (11).to_bytes(2, 'little')
    (fixtures/(new+'.hex')).write_text(encoded.hex(' ')+'\n')

for old, new, version in [
    ('header-v11', 'header-v12', 12),
    ('header-config-v11', 'header-config-v12', 12),
    ('inode-inline-v14', 'inode-inline-v15', 15),
    ('inode-chunks-v14', 'inode-chunks-v15', 15),
    ('inode-object-v14', 'inode-object-v15', 15),
]:
    encoded = bytearray.fromhex((fixtures/(old+'.hex')).read_text())
    encoded[8:10] = version.to_bytes(2, 'little')
    if old == 'header-config-v11':
        # Postcard unsigned varints for interval=300, retention=86400, budget=100000.
        assert encoded[-1] == 0  # Empty extension list.
        encoded[-1:-1] = bytes.fromhex('ac 02 80 a3 05 a0 8d 06')
    elif old in ('inode-inline-v14', 'inode-chunks-v14'):
        assert encoded[-1] == 0
        encoded[-1:-1] = bytes([0])  # No writeback receipt.
    encoded[12:16] = (len(encoded)-16).to_bytes(4, 'little')
    (fixtures/(new+'.hex')).write_text(encoded.hex(' ')+'\n')

for name, version in [('header', 13), ('header-config', 13),
                      ('inode-inline', 16), ('inode-chunks', 16), ('inode-object', 16)]:
    encoded = bytearray.fromhex((fixtures / f'{name}-v{version-1}.hex').read_text())
    encoded[8:10] = version.to_bytes(2, 'little')
    if name in ('inode-inline', 'inode-chunks'):
        assert encoded[-1] == 0
        encoded[-2:-2] = bytes(4)  # Inline tag, empty map, absent access and default ACLs.
        encoded[12:16] = (len(encoded)-16).to_bytes(4, 'little')
    (fixtures / f'{name}-v{version}.hex').write_text(encoded.hex(' ')+'\n')

# Namespace v11 requires the new GC protocol from every writer.
for name in ('header', 'header-config'):
    encoded = bytearray.fromhex((fixtures / f'{name}-v13.hex').read_text())
    encoded[8:10] = (14).to_bytes(2, 'little')
    (fixtures / f'{name}-v14.hex').write_text(encoded.hex(' ')+'\n')

# Namespace v12 publishes an independent GC root.
for name in ('header', 'header-config'):
    encoded = bytearray.fromhex((fixtures / f'{name}-v14.hex').read_text())
    encoded[8:10] = (15).to_bytes(2, 'little')
    (fixtures / f'{name}-v15.hex').write_text(encoded.hex(' ')+'\n')

# The GC root now publishes two RC partitions and WAL grants are durable.
for name in ('header', 'header-config'):
    encoded = bytearray.fromhex((fixtures / f'{name}-v15.hex').read_text())
    encoded[8:10] = (16).to_bytes(2, 'little')
    (fixtures / f'{name}-v16.hex').write_text(encoded.hex(' ')+'\n')

for name in ('header', 'header-config'):
    encoded = bytearray.fromhex((fixtures / f'{name}-v16.hex').read_text())
    encoded[8:10] = (17).to_bytes(2, 'little')
    (fixtures / f'{name}-v17.hex').write_text(encoded.hex(' ')+'\n')
