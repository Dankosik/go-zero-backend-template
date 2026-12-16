# Generated contract bindings

[Contract sources](../../api/README.md) · [Generation policy](../../dev/README.md)

Reserve this path for generated wire bindings consumed by more than one service. The owning service reviews changes at the source. Keep transport-specific local types in the owning service when sharing is unnecessary.

Pin the generator and plugins. Regenerate from a clean checkout and verify a clean diff. Never hand-edit generated files. Adapters convert these types into local models. The business domain and generic infrastructure modules remain independent of shop-specific bindings.
