$wt = "C:\Users\visse\.copilot\repos\copilot-worktrees\Velocity-workflow\unitbuilds-vigilant-lamp"
$engineDir = "$wt\velocity-workflow-engine\src"

# Fix deployment_flexibility.rs - add AtomicU32 import
$file = "$engineDir\deployment_flexibility.rs"
$c = [System.IO.File]::ReadAllText($file)
$c = $c.Replace(
    "use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};",
    "use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};"
)
[System.IO.File]::WriteAllText($file, $c)
Write-Host "Fixed AtomicU32 import"

# Fix lib.rs - remove DeploymentManager and DeploymentStatus from export since they already exist
$lib = "$engineDir\lib.rs"
$l = [System.IO.File]::ReadAllText($lib)
$l = $l.Replace(
    "    DeploymentManager, DeploymentStatus,",
    "    DeploymentManager as FlexDeploymentManager, DeploymentStatus as FlexDeploymentStatus,"
)
[System.IO.File]::WriteAllText($lib, $l)
Write-Host "Fixed lib.rs exports"
Write-Host "Done!"
