"""Extract only the selected paper/method sources from the pinned release."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[2]


def sha(data):
    return hashlib.sha256(data).hexdigest()


def repair_fonts(reader):
    """Recover broken PDF Unicode maps from the PDF's own encoding/font data."""
    from pypdf._codecs import adobe_glyphs
    from pypdf.generic import DecodedStreamObject, NameObject
    from reportlab.pdfbase.ttfonts import TTFontFile
    seen = set(); repaired = []

    def visit(resources):
        for reference in resources.get('/Font', {}).values():
            font = reference.get_object()
            if id(font) in seen:
                continue
            seen.add(id(font)); mapping = {}
            encoding = font.get('/Encoding')
            if hasattr(encoding, 'get_object'):
                encoding = encoding.get_object()
            if isinstance(encoding, dict):
                code = 0
                for item in encoding.get('/Differences', []):
                    if isinstance(item, int):
                        code = item
                    else:
                        glyph = str(item)
                        # TeX's larger delimiters retain the same character meaning.
                        glyph = re.sub(r'(?:bigg|Bigg|big|Big)$', '', glyph)
                        if glyph in adobe_glyphs:
                            mapping[code] = adobe_glyphs[glyph]
                        code += 1
            elif encoding == '/Identity-H' and '/DescendantFonts' in font:
                descendant = font['/DescendantFonts'][0].get_object()
                original = font.get('/ToUnicode')
                cmap = original.get_object().get_data() if original else b''
                # Some diagram fonts map only space, leaving all other glyph IDs raw.
                if (b'<0020><0020><0020>' in cmap and b'1 beginbfrange' in cmap
                        and b'beginbfchar' not in cmap
                        and descendant.get('/CIDToGIDMap', '/Identity') == '/Identity'):
                    descriptor = descendant['/FontDescriptor']
                    if '/FontFile2' in descriptor:
                        embedded = descriptor['/FontFile2'].get_data()
                        for char, glyph in sorted(TTFontFile(io.BytesIO(embedded)).charToGlyph.items(), reverse=True):
                            if glyph and 32 <= char < 65535:
                                mapping[glyph] = chr(char)
            if mapping:
                original = font.get('/ToUnicode')
                cmap = original.get_object().get_data() if original else (
                    b'begincmap\n1 begincodespacerange\n<00><FF>\nendcodespacerange\nendcmap\n')
                width = 4 if encoding == '/Identity-H' else 2
                pairs = [f'<{code:0{width}X}><{value.encode("utf-16-be").hex()}>'
                         for code, value in sorted(mapping.items()) if value and ord(value[0]) >= 32]
                addition = (str(len(pairs)) + ' beginbfchar\n' + '\n'.join(pairs) + '\nendbfchar\n').encode()
                stream = DecodedStreamObject(); stream.set_data(cmap.replace(b'endcmap', addition + b'endcmap'))
                font[NameObject('/ToUnicode')] = stream
                repaired.append(str(font.get('/BaseFont')))
        for reference in resources.get('/XObject', {}).values():
            obj = reference.get_object()
            if '/Resources' in obj:
                visit(obj['/Resources'])

    for page in reader.pages:
        visit(page['/Resources'])
    return repaired


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, default=ROOT / '.open-binder-design/literature-prompts.zip')
    parser.add_argument('--output', type=Path, default=ROOT / '.open-binder-design/literature-selected')
    args = parser.parse_args()
    manifest = json.loads((ROOT / 'campaign-literature/manifest.json').read_text())
    if not manifest['entries']:
        raise ValueError('Expected selected sources')
    if args.output.exists():
        raise ValueError('Output must be a new directory')
    pin = manifest['derived_from']
    if not args.archive.exists():
        args.archive.parent.mkdir(parents=True, exist_ok=True)
        url = (f"https://huggingface.co/datasets/{pin['repository']}/resolve/"
               f"{pin['revision']}/prompts/protein_binder_design_prompts_release.zip")
        with urllib.request.urlopen(url, timeout=120) as response, args.archive.open('wb') as out:
            shutil.copyfileobj(response, out)
    with args.archive.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    if digest != pin['archive_sha256']:
        raise ValueError('Release archive checksum mismatch')
    output = args.output
    (output / 'corpus').mkdir(parents=True)
    import pypdf
    import reportlab
    extractor = 'pypdf ' + pypdf.__version__ + ', font-map recovery with reportlab ' + reportlab.Version
    with zipfile.ZipFile(args.archive) as archive:
        prefix = next(n for n in archive.namelist() if n.endswith('MANIFEST.sha256')).rsplit('/', 1)[0] + '/'
        checks = {}
        for line in archive.read(prefix + 'MANIFEST.sha256').decode().splitlines():
            digest, size, name = line.split(None, 2)
            checks[name] = (digest, int(size))
        catalogue = list(csv.DictReader(io.StringIO(archive.read(prefix + 'REDISTRIBUTION_NOTES.csv').decode())))
        selected = [r for r in catalogue if r['category'] == 'prompt_cited_paper']
        if {r['source_id'] for r in selected} != {e['id'] for e in manifest['entries']}:
            raise ValueError('Selection differs from the released source catalogue')
        with (output / 'sources.csv').open('w') as out:
            writer = csv.DictWriter(out, fieldnames=selected[0].keys()); writer.writeheader(); writer.writerows(selected)
        for entry in manifest['entries']:
            # Validate every mapped original, even when a full PDF and split copies coexist.
            originals = {}
            for name in entry['release_files']:
                data = archive.read(prefix + name)
                if (sha(data), len(data)) != checks[name]:
                    raise ValueError('Source checksum mismatch: ' + name)
                originals[name] = data
            text_files = [n for n in originals if n.endswith(('.txt', '.md'))]
            page_count = None
            repaired = []; escaped = {}
            if text_files:
                if len(text_files) != 1:
                    raise ValueError('Ambiguous source text: ' + entry['id'])
                chosen = text_files
                text = originals[chosen[0]].decode('utf-8')
                method = 'Released full text/source markdown, unchanged'
            else:
                full = [n for n in originals if not re.search(r'\(pp\d+-\d+ of \d+\)', n)]
                chosen = full or sorted(originals, key=lambda n: int(re.search(r'\(pp(\d+)-', n)[1]))
                ranges = [re.search(r'\(pp(\d+)-(\d+) of (\d+)\)', n) for n in chosen]
                if not full:
                    pages = [i for r in ranges for i in range(int(r[1]), int(r[2]) + 1)]
                    if len({int(r[3]) for r in ranges}) != 1 or pages != list(range(1, int(ranges[0][3]) + 1)):
                        raise ValueError('Incomplete or overlapping page parts: ' + entry['id'])
                chunks = []; page_count = 0
                for name, page_range in zip(chosen, ranges):
                    data = originals[name]
                    reader = pypdf.PdfReader(io.BytesIO(data))
                    repaired.extend(repair_fonts(reader))
                    if page_range and len(reader.pages) != int(page_range[2]) - int(page_range[1]) + 1:
                        raise ValueError('PDF part page count differs from its name')
                    page_count += len(reader.pages)
                    chunks.append('\n\n'.join(page.extract_text() or '' for page in reader.pages))
                text = '\n\n'.join(chunks)
                for char in sorted(set(text)):
                    if ord(char) < 32 and char not in '\n\r\t':
                        label = f'U+{ord(char):04X}'
                        escaped[label] = text.count(char)
                        text = text.replace(char, '[PDF glyph ' + label + ']')
                method = extractor
            if not text.strip():
                raise ValueError('Empty source text: ' + entry['id'])
            data = text.encode('utf-8')
            (output / entry['text_file']).write_bytes(data)
            entry.update(text_sha256=sha(data), text_bytes=len(data), extraction=method,
                         recovered_font_maps=repaired, escaped_pdf_glyphs=escaped,
                         extracted_pdf_pages=page_count,
                         used_release_files=[{'path':n, 'sha256':sha(originals[n]), 'bytes':len(originals[n])} for n in chosen])
            print(entry['id'], len(data), 'bytes', flush=True)
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    index = ['# Selected sources', '', manifest['selection'], '',
             '| Source | Released title |', '| --- | --- |']
    index += [f"| [{e['id']}]({e['text_file']}) | {e['title']} |" for e in manifest['entries']]
    (output / 'INDEX.md').write_text('\n'.join(index) + '\n')
    (output / 'SHA256SUMS').write_text(''.join(sha(p.read_bytes()) + '  ' + p.relative_to(output).as_posix() + '\n'
        for p in sorted(output.rglob('*')) if p.is_file() and p.name != 'SHA256SUMS'))
    print('Prepared selected sources at', output, flush=True)


if __name__ == '__main__':
    main()
