"""Dispatch migration before the service layer creates cache directories."""
import sys


def main():
    if sys.argv[1:2] == ["migrate"]:
        from .migration import migrate
        return migrate(sys.argv[2:])
    from .brain_cli import main as cli
    return cli()
