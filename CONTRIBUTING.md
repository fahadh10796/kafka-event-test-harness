# Contributing

Thanks for your interest. This is a small, dependency-free portfolio project —
contributions that keep it that way are welcome.

## Ground rules

- **Python 3.10+, standard library only** for the default path. Optional
  extras must stay optional and clearly documented.
- **No secrets, no real company or customer data.** All sample data must be
  generic and synthetic.
- **Honest numbers.** If you change behaviour, update the README results and
  demo output to match a real run.

## Workflow

1. Fork and branch from `main`.
2. Make your change, with a test where behaviour changes.
3. Run the checks locally:

   ```bash
   python3 -m unittest discover -s tests -v
   python3 main.py
   ```

4. Open a pull request describing what changed and why. CI runs the same
   checks on Python 3.10 and 3.12.

## Reporting bugs

Use the bug-report issue template and include the exact command, its full
output, and your Python version.
