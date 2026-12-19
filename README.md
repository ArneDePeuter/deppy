<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/ArneDePeuter/deppy/master/docs/logo-dark.svg">
    <img src="https://raw.githubusercontent.com/ArneDePeuter/deppy/master/docs/logo.svg" alt="Deppy" height="110">
  </picture>
</h1>

Describe a pipeline as a graph of dependencies, and Deppy runs whatever can run at the same time in parallel.

Each step is a plain Python function, and each edge says which result goes into which argument. A step can depend on any number of earlier steps.

## Features

- Runs steps that don't depend on each other at the same time
- Works with normal and async functions, and can move slow functions to a thread
- Loops: run a step once for every item in a list
- Draws the graph, which helps when debugging
- Blueprints: define a pipeline as a class, with its settings and secrets
- A helper that turns a blueprint into a dlt source

## Installation

Deppy has support for python 3.11 and above.

To install Deppy, run:

```bash
pip install dep-python
```

If you want to use the helpers which have external dependencies, you can install them by running:

```bash
pip install 'dep-python[<helper>]'
```

Supported helpers with external dependencies are:
- asyncclient
- dlt

## Quick start

A small example:

```python
from deppy import Deppy

def get_list():
    return ["world!", "everyone!", "deppy!"]

def say_hello(to):
    return f"Hello {to}"

deppy = Deppy()

get_list_node = deppy.add_node(func=get_list)
say_hello_node = deppy.add_node(func=say_hello)
deppy.add_edge(get_list_node, say_hello_node, input_name="to", loop=True)

result = deppy.execute()
print(result.query(say_hello_node))  # ['Hello world!', 'Hello everyone!', 'Hello deppy!']
```

## Documentation

See the [documentation](https://github.com/ArneDePeuter/deppy/tree/master/docs) for everything Deppy can do, and the [examples](https://github.com/ArneDePeuter/deppy/tree/master/examples) for complete scripts.
