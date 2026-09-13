using Grpc.Core;
using Grpc.Core.Interceptors;
using Velocity.Workflow.Core;

namespace Velocity.Workflow.Server;

/// <summary>
/// gRPC server interceptor that enforces authentication/authorization and rate limiting.
/// Supports two auth modes:
/// 1. JWT Bearer tokens (when JwtTokenValidator is enabled) — validates signature, expiry, extracts claims
/// 2. Legacy subject:role format (fallback when JWT is not configured)
/// </summary>
public class AuthRateLimitInterceptor : Interceptor
{
    private readonly WorkflowRuntime _runtime;
    private readonly ILogger<AuthRateLimitInterceptor> _logger;
    private readonly JwtTokenValidator? _jwtValidator;

    /// <summary>Permission codes matching the Rust FFI mapping in auth.rs.</summary>
    /// <remarks>
    /// These MUST match the velocity_engine_auth_check FFI mapping:
    /// 0=StartWorkflow, 1=SignalWorkflow, 2=QueryWorkflow, 3=TerminateWorkflow,
    /// 4=CancelWorkflow, 5=DescribeWorkflow, 6=ListWorkflows, 7=AdminAccess
    /// </remarks>
    private const uint PERM_START_WORKFLOW = 0;
    private const uint PERM_QUERY_WORKFLOW = 2;
    private const uint PERM_DESCRIBE_WORKFLOW = 5;
    private const uint PERM_LIST_WORKFLOWS = 6;
    private const uint PERM_ADMIN_ACCESS = 7;

    /// <summary>RPCs that are read-only and require only read permissions.</summary>
    /// <remarks>
    /// Method paths MUST match the proto package: velocity.workflow.v1.WorkflowService
    /// A wrong prefix (e.g. /workflow.WorkflowService/) causes every read-only RPC to
    /// fall through to the default PERM_START_WORKFLOW, denying reader-role access.
    /// </remarks>
    private static readonly HashSet<string> ReadOnlyMethods = new(StringComparer.OrdinalIgnoreCase)
    {
        "/velocity.workflow.v1.WorkflowService/DescribeWorkflow",
        "/velocity.workflow.v1.WorkflowService/ListWorkflows",
        "/velocity.workflow.v1.WorkflowService/CountWorkflows",
        "/velocity.workflow.v1.WorkflowService/ListArchivedWorkflows",
        "/velocity.workflow.v1.WorkflowService/DescribeNamespace",
        "/velocity.workflow.v1.WorkflowService/ListNamespaces",
        "/velocity.workflow.v1.WorkflowService/DescribeTaskQueue",
        "/velocity.workflow.v1.WorkflowService/PollActivityTaskQueue",
        "/velocity.workflow.v1.WorkflowService/QueryWorkflow",
        "/velocity.workflow.v1.WorkflowService/DescribePartition",
        "/velocity.workflow.v1.WorkflowService/DescribeSaga",
        "/velocity.workflow.v1.WorkflowService/DescribeWorkers",
        "/velocity.workflow.v1.WorkflowService/ListSchedules",
        "/velocity.workflow.v1.WorkflowService/DescribeSchedule",
        "/velocity.workflow.v1.WorkflowService/ListConfigKeys",
    };

    /// <summary>RPCs that require PERM_ADMIN_ACCESS (namespace management, batch ops).</summary>
    private static readonly HashSet<string> AdminMethods = new(StringComparer.OrdinalIgnoreCase)
    {
        "/velocity.workflow.v1.WorkflowService/RegisterNamespace",
    };

    public AuthRateLimitInterceptor(
        WorkflowRuntime runtime,
        ILogger<AuthRateLimitInterceptor> logger,
        JwtTokenValidator? jwtValidator = null)
    {
        _runtime = runtime;
        _logger = logger;
        _jwtValidator = jwtValidator;
    }

    public override Task<TResponse> UnaryServerHandler<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        UnaryServerMethod<TRequest, TResponse> continuation)
    {
        // ── Extract caller identity from metadata ──────────────────────────
        var authHeader = context.RequestHeaders.Get("authorization")?.Value;
        string? subject = null;
        string? role = null;

        if (!string.IsNullOrEmpty(authHeader))
        {
            if (authHeader.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
            {
                var token = authHeader["Bearer ".Length..].Trim();

                // Try JWT validation first if enabled
                if (_jwtValidator is { IsEnabled: true })
                {
                    var claims = _jwtValidator.Validate(token);
                    if (claims is null)
                    {
                        _logger.LogWarning("JWT validation failed for request to {Method}", context.Method);
                        throw new RpcException(new Status(StatusCode.Unauthenticated,
                            "Invalid or expired JWT token"));
                    }

                    subject = claims.Subject;
                    // Use the highest-privilege role for authorization
                    role = SelectHighestRole(claims.Roles);

                    _logger.LogDebug("JWT authenticated: subject={Subject} roles={Roles} expires={Expires}",
                        subject, string.Join(",", claims.Roles), claims.ExpiresAt);
                }
                else
                {
                    // Legacy: treat the bearer value as the subject directly
                    subject = token;
                    role = "operator";
                }
            }
            else if (authHeader.Contains(':'))
            {
                // Legacy subject:role format
                var parts = authHeader.Split(':', 2);
                subject = parts[0];
                role = parts[1];
            }
            else
            {
                subject = authHeader;
                role = "reader";
            }
        }

        // ── Determine required permission for this RPC ─────────────────────
        var methodPath = context.Method;
        uint requiredPerm;
        if (AdminMethods.Contains(methodPath))
            requiredPerm = PERM_ADMIN_ACCESS;
        else if (ReadOnlyMethods.Contains(methodPath))
            requiredPerm = PERM_LIST_WORKFLOWS; // Read-only: check ListWorkflows permission
        else
            requiredPerm = PERM_START_WORKFLOW; // Default: write for workflow mutations

        // ── Authorize (reject if JWT enabled but no valid auth provided) ──────
        if (subject is not null && role is not null)
        {
            _logger.LogDebug("Auth check: subject={Subject} role={Role} perm={Perm} method={Method}",
                subject, role, requiredPerm, methodPath);
            if (!_runtime.Authorize(subject, role, requiredPerm))
            {
                _logger.LogWarning("Authorization denied: subject={Subject} role={Role} method={Method}",
                    subject, role, methodPath);
                throw new RpcException(new Status(StatusCode.PermissionDenied,
                    $"Authorization denied for role '{role}' on method '{methodPath}'"));
            }
        }
        else if (_jwtValidator is { IsEnabled: true })
        {
            // JWT auth is enabled but no valid credentials were provided
            _logger.LogWarning("Authentication required but not provided for method {Method}", methodPath);
            throw new RpcException(new Status(StatusCode.Unauthenticated,
                "Authentication required. Provide valid JWT Bearer token in Authorization header."));
        }

        // ── Rate limit check ───────────────────────────────────────────────
        // Extract namespace from request metadata or use a default bucket
        var nsHeader = context.RequestHeaders.Get("x-namespace")?.Value ?? "default";
        ulong namespaceId = _runtime.ResolveNamespace(nsHeader);

        if (!_runtime.TryRateLimit(namespaceId))
        {
            _logger.LogWarning("Rate limit exceeded: namespace={Namespace} method={Method}",
                nsHeader, methodPath);
            throw new RpcException(new Status(StatusCode.ResourceExhausted,
                $"Rate limit exceeded for namespace '{nsHeader}'"));
        }

        // ── Proceed to the actual handler ──────────────────────────────────
        return continuation(request, context);
    }

    /// <summary>
    /// Select the highest-privilege role from a list of JWT roles.
    /// Priority: admin > operator > writer > reader
    /// </summary>
    private static string SelectHighestRole(List<string> roles)
    {
        if (roles.Contains("admin", StringComparer.OrdinalIgnoreCase)) return "admin";
        if (roles.Contains("operator", StringComparer.OrdinalIgnoreCase)) return "operator";
        if (roles.Contains("writer", StringComparer.OrdinalIgnoreCase)) return "writer";
        return roles.FirstOrDefault() ?? "reader";
    }
}
