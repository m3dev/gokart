import subprocess
import sys
import unicodedata


def forbidden(char: str) -> bool:
    return (
        unicodedata.category(char) in {'Cf', 'Co'}
        or char in '\u034f\u115f\u1160\u3164\uffa0'
        or '\u180b' <= char <= '\u180f'
        or '\ufe00' <= char <= '\ufe0f'
        or '\U000e0000' <= char <= '\U000e01ef'
    )


def check(label: str, data: bytes) -> bool:
    try:
        text = data.decode('utf-8')
    except UnicodeDecodeError as error:
        print(f'{label}: invalid UTF-8 at byte {error.start + 1}', file=sys.stderr)
        return False

    valid = True
    for line, value in enumerate(text.split('\n'), 1):
        for column, char in enumerate(value, 1):
            if forbidden(char):
                print(f'{label}:{line}:{column}: U+{ord(char):04X}', file=sys.stderr)
                valid = False
    return valid


def main() -> int:
    entries = subprocess.check_output(['git', 'ls-files', '--stage', '-z'])
    valid = True
    for entry in entries.split(b'\0'):
        if not entry:
            continue
        metadata, path = entry.split(b'\t', 1)
        oid = metadata.split()[1].decode('ascii')
        label = ascii(path.decode('utf-8', 'surrogateescape')).replace('##[', r'\x23#[')
        valid &= check(f'path {label}', path)
        blob = subprocess.run(['git', 'cat-file', 'blob', oid], check=False, capture_output=True)
        if blob.returncode:
            print(f'{label}: cannot read blob {oid}', file=sys.stderr)
            valid = False
            continue
        valid &= check(label, blob.stdout)
    return int(not valid)


if __name__ == '__main__':
    sys.exit(main())
