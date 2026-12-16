# Converting Scylla code to C++20 modules

Scylla's dependencies (the standard library, fmt, Seastar, Boost, Abseil, ...)
are consumed as C++20 modules (`import std;`, `import seastar;`, ...). Scylla's
own code is being converted too, bottom-up, one header at a time. This document
describes how such a conversion is done, and the pitfalls found so far.

## How the build finds modules

Nothing needs to be registered anywhere.

- Every `*.cppm` file in the tree is a **module interface unit**. configure.py
  and CMake find them by globbing; neither names any module.
- Every `*.cc` file that begins with `module <name>;` (before any `#include`
  or `import`) is a **module implementation unit** of that module. configure.py
  finds those too, and links them wherever the module is used.
- configure.py scans every compile with `clang-scan-deps` (P1689) at build
  time, so a translation unit depends only on the modules it actually imports.

Adding, removing or renaming a `.cppm` file, or adding or removing a
`module <name>;` line, regenerates `build.ninja` (configure.py) or re-globs
(CMake) automatically.

## Interface and implementation

A converted header becomes an interface unit; its `.cc` file, if it has one,
becomes an implementation unit of the same module:

| Before                  | After                                          |
|-------------------------|------------------------------------------------|
| `utils/foo.hh`          | `utils/foo.cppm`: `export module utils.foo;`   |
| `utils/foo.cc`          | `utils/foo.cc`: `module utils.foo;`            |
| `#include "utils/foo.hh"` | `import utils.foo;`                          |

Keep this split. Put declarations, and inline, `constexpr` and template
definitions, in the interface unit. Put the bodies of other functions in the
implementation unit, as you would have in the `.cc` file.

This matters for rebuild times. An edit to an implementation unit recompiles
only that file. An edit to an interface unit, however small, changes its BMI
(clang records source locations and file sizes in it), and every translation
unit that imports the module recompiles. Defining a non-inline function inside
the interface unit is therefore no cheaper to edit than defining it in a header
was. (In a named module, a member function defined inside its class is not
implicitly inline.)

A `.cc` file can become an implementation unit only if everything it includes
is a module or a macro-only header. Otherwise it stays an ordinary translation
unit; see [Attachment](#attachment-extern-c) below.

## Choosing what to convert

- **Bottom-up.** A module may only import modules. A header can be converted
  once every Scylla header it includes is a module, except macro-only headers
  such as `utils/assert.hh`, which go in the module's global module fragment.
  To find candidates, look for headers whose Scylla includes are all converted.
- **Sealed.** Once a header is a module, nothing includes it any more:
  convert all of its includers to `import` in the same commit. This includes
  generated code: `idl-compiler.py` passes `import` declarations through, and
  the ANTLR grammar `cql3/Cql.g` has imports of its own.
- **Granularity.** A module may group several headers that are always used
  together (e.g. `utils.lsa_containers`: bptree, intrusive_btree,
  compact-radix-tree and friends), as partitions of one module. Don't group
  headers if that makes edits rebuild more than they need to: a translation
  unit that imports a module pays for everything the module imports, and is
  rebuilt when any part of it changes. For example, `utils.allocation_strategy`
  is a module of its own, because more code uses the allocator than the LSA
  containers, and every former `*_fwd.hh` header is its own small module.

## Doing the conversion

1. `git mv foo.hh foo.cppm`, so that history follows the file.
2. Replace `#pragma once` with the module declaration, and move the imports
   after it. Textual includes that remain (macro-only headers) go in a global
   module fragment before it:

   ```cpp
   module;

   #include "utils/assert.hh"

   export module utils.foo;

   import std.compat;
   import seastar;
   import utils.bar;

   export {
   ...
   } // export
   ```

3. Wrap the declarations in `export { ... }`, or `export extern "C++" { ... }`
   (see [Attachment](#attachment-extern-c)).
4. Replace `#include "foo.hh"` with `import utils.foo;` in every includer.
5. If the `.cc` file can become an implementation unit, replace its
   `#include "foo.hh"` with `module utils.foo;` as its first line, followed by
   its own imports.
6. Fix the includers that relied on names reaching them through `foo.hh`. A
   module does not re-export what it imports, so a file that used, say,
   `seastar::format` or `utils::UUID` only because `foo.hh` included or
   imported their header must now import the module that provides them.
   Prefer adding the import to the file that needs it over adding
   `export import` to the module; use `export import` only when the
   re-exported module is genuinely part of the interface.

### Measuring

Each conversion commit should show its effect on compile time. Pick two or
three translation units that use the module, of moderate size so the change
isn't lost in noise, including the module's implementation unit if it has one,
and compare `perf stat -e instructions:u` (more stable than wall time on a busy
machine) and maximum RSS of compiling them, before and after, in dev mode.
Include the numbers in the commit message.

## Attachment: `extern "C++"`

A declaration in a module's purview is *attached* to the module: it can only
be defined in that module's units. Code in ordinary (non-module) translation
units cannot define it, and cannot even declare it again.

So if a module's declarations are defined by a `.cc` file that remains an
ordinary translation unit, attach them to the global module instead:

```cpp
// Attached to the global module: utils/foo.cc, an ordinary translation
// unit, defines the members.
export extern "C++" {
...
}
```

`extern "C++"` has another use: a class attached to the global module can
still be forward-declared textually (`class foo;`) in headers that need only
its name, without importing the module. That is better for rebuild times
than a module of forward declarations. A class attached to a named module
cannot be forward-declared outside it; if headers need just its name, give it
a small forward-declaration module (e.g. `utils.managed_bytes.fwd`).

## Pitfalls

- **Out-of-line member definitions cannot be exported.** A definition such as
  `inline void foo::bar() { ... }`, or of a nested class
  (`class basic_fragmented_buffer<Buffer>::view { ... };`), inside an
  `export { }` block is an error ("cannot export ... as it is not at namespace
  scope"). Close the export block around it. With `extern "C++"`, nest the
  other way round, so the definition stays attached to the global module:

  ```cpp
  extern "C++" {
  export {
  class foo { void bar(); };
  } // export

  inline void foo::bar() { }

  export {
  ...
  } // export
  } // extern "C++"
  ```

- **No internal linkage in exports.** Namespace-scope `static constexpr`
  variables and `static` functions cannot be exported; make them `inline
  constexpr` and `inline`.
- **No macros across the module boundary.** A module exports no macros, and
  sees none from its importers. A header that defines macros for its
  includers, or changes its behaviour based on macros they define, must be
  changed first: use constants and template parameters instead (see
  `utils/exceptions.cppm`). Macros defined on the compiler command line are
  visible everywhere.
- **No standard library macros.** A file that imports the standard library
  does not see the macros its headers define (`__GLIBCXX__`,
  `__cpp_lib_chrono`, ...), and a header that relied on such a macro reaching
  it textually silently changes behaviour when the textual include goes away.
  Test the language (`__cplusplus`), a compiler macro, or a macro the build
  system defines (e.g. `SCYLLA_LIBSTDCXX`).
- **No textual standard headers next to `import std`, with clang before
  8d6825cd6b00.** A textual `<type_traits>` in a file that also imports `std`
  made the `requires` clause of a declaration and of its out-of-line
  definition compare unequal when it named a variable template (e.g.
  `std::is_invocable_r_v`): one reference reached the template directly, the
  other through the std module's `export using`, and clang hashed them
  differently ("out-of-line definition does not match any declaration").
  Concepts were not affected. Fixed upstream by 8d6825cd6b00 (#249391); with
  an older clang, use `import std.compat;` instead of the include.
- **C library headers in a global module fragment are fine, but their
  names don't reach importers.** A module that includes `<sys/types.h>` in its
  global module fragment does not make `ssize_t` visible to importers, so a
  file that used to get it through the old header fails with "missing
  '#include <sys/types.h>'". If two imported modules carry the header and the
  file then includes it textually, clang's error recovery used to follow that
  one real error with dozens of bogus "typedef redefinition with different
  types ('struct __fsid_t' vs 'struct __fsid_t')" errors: fix the first error
  and they all go away (`-Xclang -fno-modules-error-recovery` shows only the
  real one). We still prefer `std::ptrdiff_t` over `ssize_t` and
  `std::byteswap` over `bswap_64` in modules, to keep them free of C headers.
- **Missing imports can change meaning silently.** Usually a name that
  no longer reaches a file is a compile error, but an overloaded operator or
  function can quietly resolve to a different candidate instead. In
  `utils/multiprecision_int.cc`, `os << x._v` lost boost's `operator<<` for
  `cpp_int` and resolved, through an implicit conversion, to the very
  `operator<<` it was defining: infinite recursion, caught only by
  `-Winfinite-recursion`. Run the tests of the code you convert.
- **Missing imports cascade.** A file that lacks `import std.compat;` can
  fail with errors that look unrelated, such as redefinitions of `max_align_t`
  in clang's own headers. Fix the first error first.

## Rebuilds

configure.py makes a module's BMI an output that is replaced only when its
content changes, and a translation unit depends only on the BMIs whose
declarations it can see: the modules it imports and, recursively, those they
re-export with `export import`. It still passes the compiler every BMI it
needs.

Together with clang's reduced BMIs, this makes some changes non-cascading (see
"Experimental Non-Cascading Changes" in clang's StandardCPlusPlusModules
documentation): when module A changes, module B that imports A is rebuilt,
but B's BMI comes out unchanged if B's interface does not use anything from A,
and B's importers are not rebuilt. In practice B's interface usually does use
A, in inline functions or templates, and then any edit to A changes B's BMI
too: clang folds the signature of every module whose declarations B's BMI
refers to into B's own signature, and that signature covers all of A's BMI,
source locations included; B also refers to A's declarations by IDs that
change when declarations are added to A. Keeping frequently edited code out
of the modules that heavily imported modules use in their inline code and
templates helps. Keeping non-inline function bodies in implementation units remains the
main way to keep edits cheap.

`--local-module-all-dependencies` makes every imported BMI, direct or
indirect, a dependency, should a missing rebuild be suspected.
