# Contributing

Thanks for helping.

## Set up

```bash
dart pub get
dart analyze
dart test
dart test -p chrome
dart test -p chrome -c dart2wasm
dart run example/example.dart
```

## Rules for every change

1. **No lost or reordered writes.** A change in behavior needs a test that fails without it.
2. **Stored lists keep loading.** A new field is optional.
3. **No runtime dependency.** Put recipes for other packages in `example/example.md`.
4. **Changelog in the same pull request**, under `## Unreleased`.
5. Every public symbol has a dartdoc comment.

## Release

Set `version:` in `pubspec.yaml`, date the changelog, and push a tag such as `v0.1.1`. The release workflow publishes it after the owner approves the run.
