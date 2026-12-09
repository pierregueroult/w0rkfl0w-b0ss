// The README, license and notice live at the repository root: pack them with the package.
import { copyFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const packageDir = join(dirname(fileURLToPath(import.meta.url)), "..");
const repositoryRoot = join(packageDir, "..", "..");
for (const file of ["README.md", "LICENSE", "NOTICE"]) {
  copyFileSync(join(repositoryRoot, file), join(packageDir, file));
}
