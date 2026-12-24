{self, ...}: {
  perSystem = {
    inputs',
    lib,
    pkgs,
    ...
  }: {
    packages.default = (pkgs.buildGoModule.override {go = inputs'.devtools.packages.go;}) {
      pname = "ormgen";
      version = "0-unstable-${self.lastModifiedDate or "0"}";

      src = lib.fileset.toSource {
        root = ../.;
        fileset = lib.fileset.difference (lib.fileset.gitTracked ../.) (
          lib.fileset.unions [
            ../flake.nix
            ../flake.lock
            ../nix
          ]
        );
      };

      vendorHash = "sha256-ZIXbxZKYqIKlQYxMjsmVDXslryM0NzsOXDEevOT5p20=";

      subPackages = ["cmd/ormgen"];

      env.CGO_ENABLED = 0;

      doCheck = true;

      meta = {
        description = "Code generator for storm models";
        homepage = "https://github.com/stubbedev/storm";
        license = lib.licenses.mit;
        mainProgram = "ormgen";
        platforms = lib.platforms.unix;
      };
    };
  };
}
