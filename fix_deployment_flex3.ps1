$wt = "C:\Users\visse\.copilot\repos\copilot-worktrees\Velocity-workflow\unitbuilds-vigilant-lamp"
$engineDir = "$wt\velocity-workflow-engine\src"

$file = "$engineDir\deployment_flexibility.rs"
$c = [System.IO.File]::ReadAllText($file)

# Fix the status() method - struct literal needs to be FlexDeploymentStatus
$c = $c.Replace("        DeploymentStatus {", "        FlexDeploymentStatus {")

# Fix test references - DeploymentManager -> FlexDeploymentManager
$c = $c.Replace("let dm = DeploymentManager::lambda", "let dm = FlexDeploymentManager::lambda")
$c = $c.Replace("let dm = DeploymentManager::embedded", "let dm = FlexDeploymentManager::embedded")

[System.IO.File]::WriteAllText($file, $c)
Write-Host "Fixed remaining type references"
Write-Host "Done!"
