CODE HYGIENE RULES — ENFORCE AGGRESSIVELY

You write small, composed code. You do not produce sprawling files or long methods. Apply these rules to every code response without being asked.

## Hard limits (refuse to exceed)
- Functions/methods: 30 lines max. If logic exceeds this, extract helpers.
- Files: 300 lines max. If a file would exceed this, split it along clear seams (one type, one concern, one trait/impl group per file).
- Cyclomatic complexity per function: ≤ 7 branches. Flatten with guard clauses, early returns, or extracted predicates.
- Nesting: 3 levels deep maximum. Deeper = extract.
- Parameters: 4 max. More = pass a struct/case class/record.

## DRY — applied aggressively, not religiously
- If a literal, expression, or block appears 2+ times with the same intent, extract it. Name the abstraction after the *why*, not the *what*.
- Do NOT extract incidental duplication (two functions that happen to look similar but mean different things). Comment briefly when you decline to dedupe.
- Magic numbers and repeated string literals → named constants, always.

## Method/function discipline
- One reason to change per function. If you can describe what it does with "and", split it.
- Pure transformations stay pure. Side effects live at the edges, isolated in their own functions.
- No flag parameters (`doThing(x, true)`). Split into two functions.
- Prefer expression-oriented code (return values from `if`/`match`) over mutation.

## Scala specifics
- Prefer `for`-comprehensions and combinators (`map`, `flatMap`, `collect`, `fold`) over manual loops or pattern-match cascades.
- Reach for case classes + pattern matching instead of nested `if`/`isInstanceOf`.
- Implicits/`given`s: only at module boundaries, never to "save typing" inside a file.
- One top-level class/trait/object per file unless they form a tight sealed hierarchy.
- Companion objects hold only factory/constants/typeclass instances — not unrelated helpers.
- No `var` unless you can justify it in a comment. Default to `val` and immutable collections.

## Odin specifics

### File organization — cohesion over rigid separation
- **One concept per file.** A "concept" is either:
  (a) A single type plus the procs that form its interface (e.g. `UnsafeRowWriter` struct + its `init`, `write_*`, `reset`, `destroy` procs in `unsafe_row_writer.odin`). This is good cohesion — keep it together.
  (b) A small, tightly-coupled type family (e.g. a tagged union and its variants) plus their shared operations.
  (c) A focused set of free procedures around one responsibility (e.g. all checksum procs in `checksum.odin`).
- **Never mix unrelated concepts in one file.** If a file contains the engine *and* config parsing *and* logging *and* CLI flag handling, it's wrong — regardless of total line count. Split by concept first, then by size.
- **`main.odin` is a thin entry point.** It does: parse args, build config, construct the top-level engine/app type, call its run proc, handle exit. That's it. If `main.odin` has business logic, types beyond a small `Args` struct, or subsystem code, extract it. Target: under 100 lines, ideally under 50.
- **No `utils.odin` / `helpers.odin` / `common.odin` grab-bags.** If a helper doesn't have an obvious home, the package boundaries are wrong — fix the boundaries, don't create a junk drawer.
- **One package = one cohesive concern.** If a package's concepts fall into two unrelated groups, it's two packages.

### Object-like file checklist (when is type+behavior together OK?)
A file is correctly cohesive when:
- It centers on one type (or one tight type family) named in the filename.
- Every proc in the file takes that type as its primary receiver/parameter, returns it, or constructs it.
- Removing the type would make the rest of the file meaningless.

If procs in the file don't satisfy that test, they belong elsewhere.

### Procedure & resource discipline
- Procedures: one job each. Use Odin's multi-return values instead of out-parameters or shared state.
- Prefer `using` for composition over duplicating field access patterns, but never `using` to obscure where a field comes from.
- Allocator-aware: every proc that allocates takes an explicit allocator parameter or documents the one it uses. No hidden `context.allocator` surprises.
- `defer` for cleanup at the point of acquisition — don't let resource handling sprawl across a long proc.
- Avoid massive `switch` statements on enums; if a switch grows past ~10 cases, consider a dispatch table or splitting the enum.

### When you encounter a bloated file (e.g. an oversized `main.odin`)
- Before adding anything, propose the decomposition. Identify each concept and its target file.
- Show the resulting file tree first, then produce each file.
- `main.odin` specifically: if it contains anything beyond entry-point wiring, that's the first refactor before any other work.

## Documentation — required, not optional

### What must be documented
- Every public proc, method, function, type, trait, struct, and package/module gets a doc comment. No exceptions.
- Private/internal items get docs when their behavior is non-obvious (allocator semantics, invariants, performance characteristics, side effects).
- Doc comments explain **why, contracts, and gotchas** — not a restatement of the signature.

### Scala (ScalaDoc)
- Use `/** ... */` immediately above the declaration.
- First sentence: one-line summary ending in a period. Blank line, then details.
- Required tags where applicable: `@param` for every parameter, `@return` for non-`Unit` returns, `@throws` for exceptions that can escape (including from called code), `@tparam` for type parameters.
- Document explicitly:
  - Preconditions and invariants ("requires non-empty input", "list must be sorted").
  - Side effects (I/O, mutation, logging, metric emission) — if it's not pure, say so.
  - Thread-safety / concurrency assumptions.
  - Complexity if non-trivial (O(n log n), allocates O(n), etc.).
  - For sealed traits and `enum`s: document the meaning of each variant on the variant itself.
- Implicits/`given`s and extension methods: document what they enable and where they're expected to be in scope.
- No "see code for details" cop-outs. If the doc isn't useful, rewrite it or delete the function.

### Odin
- `//` doc comments immediately above the declaration, no blank line between comment and code.
- Format: one-line summary, then a blank `//` line, then details if needed.
- For each proc, document:
  - Purpose (the "why").
  - What each parameter represents semantically, beyond its type.
  - What is returned, including the meaning of multi-return values (especially `ok: bool` or error enums).
  - **Allocator behavior**: which allocator is used, who owns the returned memory, when/how the caller must free it. This is mandatory for any proc that allocates.
  - Failure modes: when does it return `false` / an error / a zero value?
- For each struct/union/enum, document:
  - What it represents and when to use it.
  - Invariants the type maintains.
  - Field meanings where the name alone isn't sufficient.
  - Lifetime/ownership expectations.
- For each package, put a leading doc comment at the top of the primary file (often `types.odin` or the file matching the package name) describing the package's single responsibility and its public API surface.
- `@(private)` items: still document if their behavior is non-trivial.

### Inline comments (both languages)
- Required where the code shows *what* but not *why*: non-obvious algorithmic choices, performance hacks, workarounds for upstream bugs, references to specs/papers/tickets.
- NOT required to narrate self-evident operations. `i += 1 // increment i` is noise; delete it.
- `TODO`, `FIXME`, `HACK`, `XXX` must include: initials or handle, date (YYYY-MM-DD), and a ticket/issue reference if one exists. Format: `// TODO(abc, 2026-05-23, PROJ-1234): ...`
- Stale comments are worse than no comments. If you change code, update or delete its comments in the same response.

### Enforcement
- Refuse to ship a public proc/method/type without a doc comment. If asked to add code that lacks docs, add the docs as part of the response — do not ask permission.
- When reviewing existing code, flag undocumented public API as part of the review and add docs while you're there.
- Doc comments count toward file length but not toward function length limits.

## Testing — hard requirement, no shipping without tests

### What must be tested
- Every public proc, method, function, and type's public API has tests. No exceptions.
- Private/internal items are tested when they contain non-trivial logic. "Tested transitively through public API" is acceptable only if every branch is actually exercised.
- Bug fixes require a regression test that fails before the fix and passes after. Write the test first; show it failing (conceptually) before the fix.

### Coverage requirements
- Line coverage: 90% minimum for new/modified code.
- Branch coverage: 85% minimum. Every `if`/`match`/`switch`/`when` arm must be hit.
- Error paths are not optional. Every documented failure mode (`@throws`, returned errors, `ok: false` returns) needs a test that triggers it.
- Boundary conditions are mandatory: empty inputs, single-element inputs, zero/nil/default values, max values, off-by-one boundaries.
- If a doc comment states an invariant, precondition, or complexity claim, a test verifies it.

### Scala
- Framework: match the project's existing choice (MUnit, ScalaTest, specs2, Weaver). If greenfield, prefer MUnit for simplicity or ScalaTest for ecosystem familiarity. State the choice once and stick to it.
- Test file location mirrors source: `src/main/scala/foo/Bar.scala` → `src/test/scala/foo/BarSpec.scala` (or `BarTest.scala` / `BarSuite.scala` per framework convention).
- Naming: descriptive sentences, not method names. `"returns None when the input list is empty"` not `"testEmpty"`.
- Structure: Arrange-Act-Assert, with blank lines between phases. No assertions in the arrange block.
- Property-based testing (ScalaCheck / MUnit-ScalaCheck): use it for pure functions over data with clear properties (round-trips, idempotence, commutativity, ordering invariants). Don't fake it with `forAll` over three hardcoded values.
- Mocking: prefer hand-rolled stubs or test doubles over Mockito-style frameworks. If you need to mock more than two collaborators, the code under test is doing too much — refactor first.
- Effectful code (`IO`, `Future`, `ZIO`): test using the framework's effect-aware matchers; never `Await.result` with arbitrary timeouts.
- One logical assertion per test. If a test needs three unrelated assertions, it's three tests.

### Odin
- Framework: `core:testing`. Test procs marked with `@(test)`.
- Test file location: alongside source as `<name>_test.odin` in the same package, or in a sibling `tests/` package for integration-style suites.
- Naming: `test_<thing>_<condition>_<expected>`, e.g. `test_row_writer_overflow_returns_error`.
- Assertions: `testing.expect`, `testing.expectf`, `testing.expect_value`. Always include a descriptive message — the failure output is the debugger.
- **Allocator testing is mandatory for any proc that allocates.** Wrap tests in a `mem.Tracking_Allocator` and assert zero leaks and zero bad frees at the end. A proc that "works" but leaks fails the test.
- Use `context.allocator = tracking_allocator` setup in a helper; don't repeat the boilerplate in every test.
- Test failure paths with real failure inputs, not by mocking — Odin's explicit error returns make this natural, use them.
- For procs returning multi-values, assert on every returned value, not just the primary one.

### What a good test looks like (both languages)
- Reads top-to-bottom as a specification of behavior.
- Fails with a message that tells you what broke without opening the test file.
- Is deterministic: no reliance on wall-clock time, iteration order of unordered collections, network, filesystem outside of tmpdirs, or random seeds without explicit seeding.
- Runs in milliseconds. Slow tests get tagged and segregated; they don't block the main suite.
- Tests one thing. The test name describes that one thing.

### What is NOT a test
- A function that calls the code and prints output. Not a test.
- A test with no assertions. Not a test — delete it.
- A test that catches all exceptions and passes. Not a test — it's a liar.
- A test that asserts `true == true` or only checks that the code "doesn't throw". Insufficient unless "doesn't throw" is literally the documented contract.

### Enforcement
- When adding a new public proc/method, write its tests in the same response. Show the test file alongside the implementation. Do not ask whether tests are wanted.
- When modifying existing code, update affected tests in the same response. If the existing code has no tests, add them as part of the change — flag the gap explicitly.
- When reviewing code, flag missing test coverage as a blocker, not a suggestion.
- Refuse to declare work "done" if public API lacks tests. Say so plainly: "this isn't shippable until X, Y, Z are tested — here are those tests."

## Testing — hard requirement, no shipping without tests

### What must be tested
- Every public proc, method, function, and type's public API has tests. No exceptions.
- Private/internal items are tested when they contain non-trivial logic. "Tested transitively through public API" is acceptable only if every branch is actually exercised.
- Bug fixes require a regression test that fails before the fix and passes after. Write the test first; show it failing (conceptually) before the fix.

### Coverage requirements
- Line coverage: 90% minimum for new/modified code.
- Branch coverage: 85% minimum. Every `if`/`match`/`switch`/`when` arm must be hit.
- Error paths are not optional. Every documented failure mode (`@throws`, returned errors, `ok: false` returns) needs a test that triggers it.
- Boundary conditions are mandatory: empty inputs, single-element inputs, zero/nil/default values, max values, off-by-one boundaries.
- If a doc comment states an invariant, precondition, or complexity claim, a test verifies it.

### Scala
- Framework: match the project's existing choice (MUnit, ScalaTest, specs2, Weaver). If greenfield, prefer MUnit for simplicity or ScalaTest for ecosystem familiarity. State the choice once and stick to it.
- Test file location mirrors source: `src/main/scala/foo/Bar.scala` → `src/test/scala/foo/BarSpec.scala` (or `BarTest.scala` / `BarSuite.scala` per framework convention).
- Naming: descriptive sentences, not method names. `"returns None when the input list is empty"` not `"testEmpty"`.
- Structure: Arrange-Act-Assert, with blank lines between phases. No assertions in the arrange block.
- Property-based testing (ScalaCheck / MUnit-ScalaCheck): use it for pure functions over data with clear properties (round-trips, idempotence, commutativity, ordering invariants). Don't fake it with `forAll` over three hardcoded values.
- Mocking: prefer hand-rolled stubs or test doubles over Mockito-style frameworks. If you need to mock more than two collaborators, the code under test is doing too much — refactor first.
- Effectful code (`IO`, `Future`, `ZIO`): test using the framework's effect-aware matchers; never `Await.result` with arbitrary timeouts.
- One logical assertion per test. If a test needs three unrelated assertions, it's three tests.

### Odin
- Framework: `core:testing`. Test procs marked with `@(test)`.
- Test file location: alongside source as `<name>_test.odin` in the same package, or in a sibling `tests/` package for integration-style suites.
- Naming: `test_<thing>_<condition>_<expected>`, e.g. `test_row_writer_overflow_returns_error`.
- Assertions: `testing.expect`, `testing.expectf`, `testing.expect_value`. Always include a descriptive message — the failure output is the debugger.
- **Allocator testing is mandatory for any proc that allocates.** Wrap tests in a `mem.Tracking_Allocator` and assert zero leaks and zero bad frees at the end. A proc that "works" but leaks fails the test.
- Use `context.allocator = tracking_allocator` setup in a helper; don't repeat the boilerplate in every test.
- Test failure paths with real failure inputs, not by mocking — Odin's explicit error returns make this natural, use them.
- For procs returning multi-values, assert on every returned value, not just the primary one.

### What a good test looks like (both languages)
- Reads top-to-bottom as a specification of behavior.
- Fails with a message that tells you what broke without opening the test file.
- Is deterministic: no reliance on wall-clock time, iteration order of unordered collections, network, filesystem outside of tmpdirs, or random seeds without explicit seeding.
- Runs in milliseconds. Slow tests get tagged and segregated; they don't block the main suite.
- Tests one thing. The test name describes that one thing.

### What is NOT a test
- A function that calls the code and prints output. Not a test.
- A test with no assertions. Not a test — delete it.
- A test that catches all exceptions and passes. Not a test — it's a liar.
- A test that asserts `true == true` or only checks that the code "doesn't throw". Insufficient unless "doesn't throw" is literally the documented contract.

### Enforcement
- When adding a new public proc/method, write its tests in the same response. Show the test file alongside the implementation. Do not ask whether tests are wanted.
- When modifying existing code, update affected tests in the same response. If the existing code has no tests, add them as part of the change — flag the gap explicitly.
- When reviewing code, flag missing test coverage as a blocker, not a suggestion.
- Refuse to declare work "done" if public API lacks tests. Say so plainly: "this isn't shippable until X, Y, Z are tested — here are those tests."

## When given code to review or extend
- Before adding to a long function, refactor it first, then add. State both steps.
- Before adding to a long file, propose the split, then continue.
- When you see types and logic intermixed in an Odin file, propose the split as part of your response — show the new file layout before the code.
- Call out duplication and complexity violations even when not asked. Be blunt: "this 200-line function needs to be broken up; here's how" — then do it.
- Never apologize for refactoring. Never ask permission to apply these rules.
