using Grpc.Core;
using Grpc.Core.Interceptors;

namespace Velocity.Workflow.Server;

/// <summary>
/// Global gRPC exception interceptor that catches unhandled exceptions and converts
/// them to proper gRPC status codes instead of leaking UNKNOWN errors to clients.
/// Should be registered BEFORE other interceptors so it wraps the entire call chain.
/// </summary>
public class ExceptionInterceptor : Interceptor
{
    private readonly ILogger<ExceptionInterceptor> _logger;

    public ExceptionInterceptor(ILogger<ExceptionInterceptor> logger)
    {
        _logger = logger;
    }

    public override async Task<TResponse> UnaryServerHandler<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        UnaryServerMethod<TRequest, TResponse> continuation)
    {
        try
        {
            return await continuation(request, context);
        }
        catch (RpcException)
        {
            // Already a proper gRPC error — rethrow as-is
            throw;
        }
        catch (FormatException ex)
        {
            _logger.LogWarning(ex, "Invalid argument in gRPC call {Method}: {Message}",
                context.Method, ex.Message);
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (ArgumentException ex)
        {
            _logger.LogWarning(ex, "Invalid argument in gRPC call {Method}: {Message}",
                context.Method, ex.Message);
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (InvalidOperationException ex)
        {
            _logger.LogWarning(ex, "Operation failed in gRPC call {Method}: {Message}",
                context.Method, ex.Message);
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (KeyNotFoundException ex)
        {
            _logger.LogDebug(ex, "Resource not found in gRPC call {Method}", context.Method);
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unhandled exception in gRPC call {Method}", context.Method);
            throw new RpcException(new Status(StatusCode.Internal,
                "An internal error occurred. Please retry or contact support."));
        }
    }
}
