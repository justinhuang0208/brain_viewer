"""Dispatch setup commands before the service layer creates cache directories."""
import sys


def main():
    argv = sys.argv[1:]
    command = next((arg for arg in argv if arg != "--json"), None)
    if command in ("init", "doctor"):
        from .onboarding import run
        argv.remove(command)
        return run(command, argv)
    if sys.argv[1:2] == ["migrate"]:
        from .migration import migrate
        return migrate(sys.argv[2:])
    from .brain_cli import main as cli
    return cli()
