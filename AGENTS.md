# AGENTS.md

Follow the Google Go Style Guide. Read it before writing code:

- https://google.github.io/styleguide/go/guide
- https://google.github.io/styleguide/go/decisions
- https://google.github.io/styleguide/go/best-practices

Read the local copies in `.cache/go-style/` (`guide.md`, `decisions.md`, `best-practices.md`). `.cache/` is gitignored, so if the copies are missing, download each page into `.cache/go-style/<page>.html` and convert it to Markdown. For test code, read the "Useful test failures" and "Test structure" sections of `decisions.md` and the "Tests" section of `best-practices.md`.

## Comments

Write a comment only to explain a non-obvious why. Leave self-explanatory code, including small test helpers, uncommented.
