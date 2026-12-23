"""usage: modules.py MODULES_DIR OUT_DIR MODULE...

Unpacks kernel modules and what they depend on, and writes the order to load
them in to OUT_DIR/order. Fails if the kernel lacks one of them.
"""
import lzma
import os
import sys

root, out, wanted = sys.argv[1], sys.argv[2], sys.argv[3:]
with open(f"{root}/modules.dep") as f:
    needs = {path: rest.split() for path, rest in (line.split(":") for line in f)}


def name(path):
    return os.path.basename(path).split(".ko")[0].replace("-", "_")


paths = {name(path): path for path in needs}
order = []


def add(path):
    if path not in order:
        for need in reversed(needs[path]):
            add(need)
        order.append(path)


for module in wanted:
    add(paths[module])
with open(f"{out}/order", "w") as f:
    for path in order:
        with open(f"{out}/{name(path)}.ko", "wb") as module:
            module.write(lzma.open(f"{root}/{path}").read())
        print(name(path), file=f)
