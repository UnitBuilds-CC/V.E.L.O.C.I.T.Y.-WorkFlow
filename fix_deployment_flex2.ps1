$wt = "C:\Users\visse\.copilot\repos\copilot-worktrees\Velocity-workflow\unitbuilds-vigilant-lamp"
$engineDir = "$wt\velocity-workflow-engine\src"

$file = "$engineDir\deployment_flexibility.rs"
$c = [System.IO.File]::ReadAllText($file)

# Rename DeploymentManager -> FlexDeploymentManager throughout the file
$c = $c.Replace("pub struct DeploymentManager", "pub struct FlexDeploymentManager")
$c = $c.Replace("impl DeploymentManager", "impl FlexDeploymentManager")
$c = $c.Replace(") -> DeploymentManager {", ") -> FlexDeploymentManager {")
$c = $c.Replace(") -> DeploymentStatus {", ") -> FlexDeploymentStatus {")
$c = $c.Replace("pub struct DeploymentStatus", "pub struct FlexDeploymentStatus")

[System.IO.File]::WriteAllText($file, $c)
Write-Host "Renamed types in deployment_flexibility.rs"

# Also fix lib.rs to use the new names directly (no alias needed)
$lib = "$engineDir\lib.rs"
$l = [System.IO.File]::ReadAllText($lib)
$l = $l.Replace(
    "    DeploymentManager as FlexDeploymentManager, DeploymentStatus as FlexDeploymentStatus,",
    "    FlexDeploymentManager, FlexDeploymentStatus,"
)
[System.IO.File]::WriteAllText($lib, $l)
Write-Host "Fixed lib.rs exports"
Write-Host "Done!"
