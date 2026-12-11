import ast
import inspect
from functools import lru_cache
from pathlib import Path
from types import CodeType


@lru_cache(maxsize=24)
def module_definitions(path, modified, size):
    data = path.read_bytes()
    tree = ast.parse(data, str(path))
    module = compile(tree, str(path), "exec", dont_inherit=True)
    code = {item.co_name: item for item in module.co_consts if isinstance(item, CodeType)}
    lines = data.decode("utf-8-sig").splitlines(keepends=True)
    result = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and not node.decorator_list:
            signature = node.args
        elif (isinstance(node, ast.ClassDef) and not node.decorator_list and not node.keywords
              and len(node.bases) == 1 and isinstance(node.bases[0], ast.Name) and node.bases[0].id == "ValueError"
              and all(isinstance(n, ast.Pass) or isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant) and isinstance(n.value.value, str)
                      for n in node.body)):
            signature = None
        else:
            continue
        result[node.name] = signature, code[node.name], "".join(lines[node.lineno - 1:node.end_lineno])
    return result


def executable_code(code):
    constants = tuple(executable_code(item) if isinstance(item, CodeType) else item for item in code.co_consts)
    return code.replace(co_firstlineno=1, co_filename="", co_linetable=b"", co_consts=constants)


def default_value(node, scope):
    if isinstance(node, ast.Name):
        return scope[node.id]
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and scope.get(node.func.id) is Path
            and len(node.args) == 1 and not node.keywords):
        return Path(ast.literal_eval(node.args[0]))
    return ast.literal_eval(node)


def node_source(symbol):
    path = Path(inspect.getfile(symbol))
    info = path.stat()
    entry = module_definitions(path, info.st_mtime_ns, info.st_size).get(symbol.__name__)
    if not entry or symbol.__qualname__ != symbol.__name__:
        raise ValueError("Node helper definition changed; reload the Owner before starting a new operation")
    signature, code, source = entry
    if inspect.isfunction(symbol) and signature is not None:
        defaults = tuple(default_value(value, symbol.__globals__) for value in signature.defaults)
        keywords = {key.arg: default_value(value, symbol.__globals__) for key, value in zip(signature.kwonlyargs, signature.kw_defaults, strict=True) if value is not None}
        if (executable_code(code) == executable_code(symbol.__code__) and defaults == (symbol.__defaults__ or ())
                and keywords == (symbol.__kwdefaults__ or {})):
            return source
    elif inspect.isclass(symbol) and symbol.__bases__ == (ValueError,) and signature is None:
        return source
    raise ValueError("Node helper behavior differs from the loaded Owner; reload before starting a new operation")
