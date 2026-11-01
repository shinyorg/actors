using System;
using System.Collections;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Text;

namespace Shiny.Actors.SourceGenerators;


enum ReturnKind { Task, TaskOfT, ValueTask, ValueTaskOfT }


/// <param name="AcceptsNull">Whether null is a valid argument - false for non-nullable value and reference types.</param>
/// <param name="CheckJson">The type involves one declared in this project, so this project must supply its JSON metadata.</param>
sealed record ParameterModel(
    string Type,
    string TypeOf,
    string Name,
    bool IsCancellationToken,
    bool IsNullableToken = false,
    bool AcceptsNull = true,
    bool CheckJson = false
);


sealed record MethodModel(
    string DeclaringInterface,
    string Name,
    string Key,
    string ReturnType,
    ReturnKind Kind,
    string? ResultType,
    string? ResultTypeOf,
    EquatableArray<ParameterModel> Parameters,
    bool OneWay,
    bool AlwaysInterleave = false,
    bool ReadOnly = false,
    bool CheckResultJson = false,
    LocationInfo? Location = null
);


sealed record InterfaceModel(
    string FullName,
    string WireName,
    string ProxyName,
    EquatableArray<MethodModel> Methods,
    EquatableArray<DiagnosticInfo> Diagnostics,
    LocationInfo? Location = null
);


sealed record CtorParameterModel(string Type, string? ServiceKey, bool Optional, string? DefaultLiteral, string? StateName = null, string? StateProvider = null, string? StateType = null);


sealed record ActorModel(
    string FullName,
    string ActorName,
    EquatableArray<string> Interfaces,
    EquatableArray<string> ImplicitStreams,
    string? StateType,
    bool OverridesStateTypeInfo,
    string? StateProvider,
    EquatableArray<CtorParameterModel> CtorParameters,
    EquatableArray<DiagnosticInfo> Diagnostics,
    LocationInfo? Location,
    bool IsValid,
    bool IsReentrant,
    int? AutoSave,
    int MaxWorkers = 0,
    string? EventType = null,
    bool OverridesEventTypeInfo = false
);


/// <param name="Types">The types declared with [JsonSerializable].</param>
/// <param name="Reachable">Those plus the types their members reach - what the context also has metadata for.</param>
sealed record ContextModel(string FullName, EquatableArray<string> Types, EquatableArray<string> Reachable);


/// <summary>
/// Where to report a diagnostic, as plain values: a <see cref="Location"/> holds its SyntaxTree, which would make every
/// model compare unequal on each edit and defeat incremental caching.
/// </summary>
sealed record LocationInfo(string FilePath, TextSpan Span, LinePositionSpan LineSpan)
{
    public static LocationInfo? From(Location? location)
        => location is { IsInSource: true, SourceTree: { } tree } ? new(tree.FilePath, location.SourceSpan, location.GetLineSpan().Span) : null;

    public Location ToLocation() => Location.Create(this.FilePath, this.Span, this.LineSpan);
}


sealed record DiagnosticInfo(DiagnosticDescriptor Descriptor, LocationInfo? Location, EquatableArray<string> Arguments)
{
    public static DiagnosticInfo Create(DiagnosticDescriptor descriptor, Location? location, params string[] args)
        => new(descriptor, LocationInfo.From(location), new EquatableArray<string>(args.ToImmutableArray()));

    public static DiagnosticInfo Create(DiagnosticDescriptor descriptor, LocationInfo? location, params string[] args)
        => new(descriptor, location, new EquatableArray<string>(args.ToImmutableArray()));

    public bool IsError => this.Descriptor.DefaultSeverity == DiagnosticSeverity.Error;

    public Diagnostic ToDiagnostic() => Diagnostic.Create(this.Descriptor, this.Location?.ToLocation(), this.Arguments.ToArray<object>());
}


/// <summary>An immutable array with value equality, so incremental steps can cache.</summary>
readonly struct EquatableArray<T> : IEquatable<EquatableArray<T>>, IEnumerable<T>
{
    readonly ImmutableArray<T> items;

    public EquatableArray(ImmutableArray<T> items) => this.items = items;

    public ImmutableArray<T> Items => this.items.IsDefault ? ImmutableArray<T>.Empty : this.items;
    public int Length => this.Items.Length;

    public bool Equals(EquatableArray<T> other) => this.Items.SequenceEqual(other.Items);
    public override bool Equals(object? obj) => obj is EquatableArray<T> other && this.Equals(other);

    public override int GetHashCode()
    {
        var hash = 17;
        foreach (var item in this.Items)
            hash = unchecked(hash * 31 + (item?.GetHashCode() ?? 0));
        return hash;
    }

    public U[] ToArray<U>() => this.Items.Cast<U>().ToArray();
    public IEnumerator<T> GetEnumerator() => ((IEnumerable<T>)this.Items).GetEnumerator();
    IEnumerator IEnumerable.GetEnumerator() => this.GetEnumerator();
}


static class EquatableArrayExtensions
{
    public static EquatableArray<T> ToEquatable<T>(this IEnumerable<T> source) => new(source.ToImmutableArray());
}
