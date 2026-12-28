"""Build one stateless warm handler with isolated reviewed read implementations."""
from __future__ import annotations
import argparse
import ast
import hashlib
import json
from pathlib import Path
import subprocess

WIRE_CLASSES=('SourceGraphReadRequest','SourceGraphReadResult')
MAX_BYTES=512*1024


def bundle(query_source,graph_source,baseline_graph_source,executor_source=None,baseline_executor_source=None,*,
           case_source=None,search_source=None,source_read_source=None,baseline_source_read_source=None,
           source_export_source=None,source_pdf_source=None,baseline_source_pdf_source=None):
    graph=ast.parse(graph_source);baseline=ast.parse(baseline_graph_source)
    def wire(tree,names):
        return {node.name:ast.dump(node,include_attributes=False) for node in tree.body
            if isinstance(node,ast.ClassDef) and node.name in names}
    if set(wire(graph,WIRE_CLASSES))!=set(WIRE_CLASSES) or wire(graph,WIRE_CLASSES)!=wire(baseline,WIRE_CLASSES):
        raise ValueError('warm_graph_wire_abi_changed')
    graph.body=[node for node in graph.body if not isinstance(node,ast.ClassDef) or node.name not in WIRE_CLASSES]
    executor_prefix=''
    search_prefix=''
    if executor_source is not None:
        executor=ast.parse(executor_source)
        baseline_executor=ast.parse(baseline_executor_source)
        def tokenizer(tree):
            return [ast.dump(node,include_attributes=False) for node in tree.body
                if isinstance(node,ast.ClassDef) and node.name=='PinnedTokenizer']
        if len(tokenizer(executor))!=1 or tokenizer(executor)!=tokenizer(baseline_executor):
            raise ValueError('warm_query_tokenizer_abi_changed')
        executor.body=[node for node in executor.body
            if not isinstance(node,ast.ClassDef) or node.name!='PinnedTokenizer']
        if search_source is not None:
            search_prefix=(
                '_warm_search = dict(__name__=__name__, __package__=__package__, __file__=__file__)\n'
                f"exec(compile({search_source!r}, '<warm-search>', 'exec'), _warm_search)\n")
            for index,node in enumerate(executor.body):
                if isinstance(node,ast.ImportFrom) and node.level==1 and node.module=='kaggle_search':
                    executor.body[index:index+1]=[ast.copy_location(ast.parse(
                        f"{item.asname or item.name} = _warm_search[{item.name!r}]").body[0],node)
                        for item in node.names]
        executor_prefix=(
            'from .kaggle_query import PinnedTokenizer\n'
            '_warm_query = dict(__name__=__name__, __package__=__package__, '
            '__file__=__file__, PinnedTokenizer=PinnedTokenizer'
            + (', _warm_search=_warm_search' if search_source is not None else '') + ')\n'
            + f"exec(compile({ast.unparse(executor)!r}, '<warm-query>', 'exec'), _warm_query)\n")
    case_prefix=(
        '_warm_case = dict(__name__=__name__, __package__=__package__, __file__=__file__)\n'
        f"exec(compile({case_source!r}, '<warm-case>', 'exec'), _warm_case)\n"
        if case_source is not None else '')

    source_prefix=''
    source_inputs=(source_read_source,baseline_source_read_source,source_export_source,
                   source_pdf_source,baseline_source_pdf_source)
    if any(value is not None for value in source_inputs):
        if any(value is None for value in source_inputs):
            raise ValueError('warm_source_inputs_missing')
        read=ast.parse(source_read_source);read_baseline=ast.parse(baseline_source_read_source)
        pdf=ast.parse(source_pdf_source);pdf_baseline=ast.parse(baseline_source_pdf_source)
        for current,original,names,reason in (
            (read,read_baseline,('SourceReadRequest','SourceReadResult'),'warm_source_wire_abi_changed'),
            (pdf,pdf_baseline,('SourceUnitPdfError',),'warm_pdf_error_abi_changed')):
            if set(wire(current,names))!=set(names) or wire(current,names)!=wire(original,names):
                raise ValueError(reason)
            current.body=[node for node in current.body
                if not isinstance(node,ast.ClassDef) or node.name not in names]

        # Same in-module AST import replacement used for graph/query/Case.
        # Only named helpers are redirected; resident modules stay intact.
        def rebind(tree,module,name,owner):
            count=0
            class Replace(ast.NodeTransformer):
                def visit_ImportFrom(self,node):
                    nonlocal count
                    if node.level!=1 or node.module!=module:return node
                    selected=[item for item in node.names if item.name==name]
                    if not selected:return node
                    if len(selected)!=1 or selected[0].asname is not None:
                        raise ValueError('warm_source_import_changed')
                    count+=1
                    node.names.remove(selected[0])
                    replacement=ast.copy_location(ast.parse(
                        f"{name} = {owner}[{name!r}]").body[0],node)
                    return ([node] if node.names else [])+[replacement]
            tree=Replace().visit(tree)
            if count!=1:raise ValueError('warm_source_import_missing')
            return ast.fix_missing_locations(tree)

        export=rebind(ast.parse(source_export_source),'source_unit_pdf',
            'render_source_unit_pdf','_warm_source_pdf')
        read=rebind(read,'source_unit_export','render_accepted_source_pdf','_warm_source_export')
        source_prefix=(
            'from .source_unit_pdf import SourceUnitPdfError\n'
            '_warm_source_pdf = dict(__name__=__name__, __package__=__package__, '
            '__file__=__file__, SourceUnitPdfError=SourceUnitPdfError)\n'
            f"exec(compile({ast.unparse(pdf)!r}, '<warm-source-pdf>', 'exec'), _warm_source_pdf)\n"
            '_warm_source_export = dict(__name__=__name__, __package__=__package__, '
            '__file__=__file__, _warm_source_pdf=_warm_source_pdf)\n'
            f"exec(compile({ast.unparse(export)!r}, '<warm-source-export>', 'exec'), _warm_source_export)\n"
            'from .kaggle_source_read import SourceReadRequest, SourceReadResult\n'
            '_warm_source_read = dict(__name__=__name__, __package__=__package__, '
            '__file__=__file__, SourceReadRequest=SourceReadRequest, '
            'SourceReadResult=SourceReadResult, _warm_source_export=_warm_source_export)\n'
            f"exec(compile({ast.unparse(read)!r}, '<warm-source-read>', 'exec'), _warm_source_read)\n")
    query=ast.parse(query_source)
    if source_prefix:
        query=rebind(query,'kaggle_source_read','source_read_deadline_ms','_warm_source_read')
        query=rebind(query,'kaggle_source_read','execute_source_read','_warm_source_read')
    replaced=0
    class IsolateGraph(ast.NodeTransformer):
        def visit_ImportFrom(self,node):
            nonlocal replaced
            if case_source is not None and node.level==1 and node.module=='kaggle_case_read':
                return ast.copy_location(ast.parse(
                    "execute_case_read = _warm_case['execute_case_read']").body[0],node)
            if executor_source is not None and node.level==1 and node.module=='kaggle_query':
                executors=[item for item in node.names if item.name in ('execute_query','execute_passage_read')]
                if not executors:return node
                node.names=[item for item in node.names if item not in executors]
                assignments=[ast.copy_location(ast.parse(
                    f"{item.asname or item.name} = _warm_query[{item.name!r}]").body[0],node) for item in executors]
                return ([node] if node.names else [])+assignments
            if node.level==1 and node.module=='kaggle_source_graph_read' and any(
                    item.name=='execute_source_graph_read' for item in node.names):
                if len(node.names)!=1 or node.names[0].asname is not None:
                    raise ValueError('warm_graph_import_changed')
                replaced+=1
                return ast.copy_location(ast.parse(
                    "execute_source_graph_read = _warm_graph['execute_source_graph_read']").body[0],node)
            return node
    query=IsolateGraph().visit(query)
    if replaced!=1:raise ValueError('warm_graph_import_missing')
    query.body=[node for node in query.body if not isinstance(node,ast.ImportFrom) or node.module!='__future__']
    source=("from __future__ import annotations\n"
        +search_prefix+executor_prefix+case_prefix+source_prefix+
        "from .kaggle_source_graph_read import SourceGraphReadRequest, SourceGraphReadResult\n"
        "_warm_graph = dict(__name__=__name__, __package__=__package__, __file__=__file__, "
        "SourceGraphReadRequest=SourceGraphReadRequest, SourceGraphReadResult=SourceGraphReadResult)\n"
        f"exec(compile({ast.unparse(graph)!r}, '<warm-source-graph>', 'exec'), _warm_graph)\n"
        +ast.unparse(ast.fix_missing_locations(query))+"\n")
    if len(source.encode())>MAX_BYTES:raise ValueError('warm_handler_budget')
    compile(source,'<warm-handler>','exec')
    return source


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reviewed-commit',required=True)
    parser.add_argument('--baseline-commit',required=True)
    parser.add_argument('--output-dir',required=True,type=Path)
    args=parser.parse_args()
    def git(*parts):return subprocess.check_output(['git',*parts],text=True).strip()
    commit=git('rev-parse',args.reviewed_commit+'^{commit}')
    baseline=git('rev-parse',args.baseline_commit+'^{commit}')
    subprocess.run(['git','merge-base','--is-ancestor',commit,'origin/main'],check=True)
    root='src/regional_knowledge/'
    def read(ref,name):return git('show',ref+':'+root+name+'.py')
    source=bundle(read(commit,'kaggle_worker_query'),read(commit,'kaggle_source_graph_read'),
        read(baseline,'kaggle_source_graph_read'),read(commit,'kaggle_query'),read(baseline,'kaggle_query'),
        case_source=read(commit,'kaggle_case_read'),
        search_source=read(commit,'kaggle_search'),
        source_read_source=read(commit,'kaggle_source_read'),
        baseline_source_read_source=read(baseline,'kaggle_source_read'),
        source_export_source=read(commit,'source_unit_export'),
        source_pdf_source=read(commit,'source_unit_pdf'),
        baseline_source_pdf_source=read(baseline,'source_unit_pdf'))
    output=args.output_dir.resolve()
    if not (output/'.artifact.json').is_file():raise ValueError('managed_artifact_directory_required')
    content=source.encode();digest=hashlib.sha256(content).hexdigest()
    target=output/('handler-'+digest+'.blob')
    with target.open('xb') as stream:stream.write(content)
    target.chmod(0o600)
    manifest=dict(reviewed_commit=commit,baseline_commit=baseline,handler_sha256=digest,
        size=len(content),file=target.name)
    (output/'warm-handler-manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    print(json.dumps(manifest))


if __name__=='__main__':main()
