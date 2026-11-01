using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Shiny.Actors.SourceGenerators;

namespace Shiny.Actors.Tests;


/// <summary>Runs the generator over small sources and checks what it reports - and that what it emits compiles.</summary>
public class GeneratorTests
{
    // everything the test process can load - the framework, Shiny.Actors and its dependencies
    static readonly MetadataReference[] References =
    [
        .. ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator)
            .Append(typeof(IActor).Assembly.Location)
            .Distinct()
            .Select(x => MetadataReference.CreateFromFile(x))
    ];

    static readonly CSharpParseOptions Parse = new(LanguageVersion.Latest);


    static CSharpCompilation Compile(string source) => CSharpCompilation.Create(
        "GeneratorTest",
        [CSharpSyntaxTree.ParseText(source, Parse, path: "Source.cs")],
        References,
        new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable)
    );


    static (List<Diagnostic> Reported, List<Diagnostic> Errors) Run(string source)
    {
        CSharpGeneratorDriver.Create([new ActorGenerator().AsSourceGenerator()], parseOptions: Parse)
            .RunGeneratorsAndUpdateCompilation(Compile(source), out var output, out var reported);

        var errors = output.GetDiagnostics().Where(x => x.Severity == DiagnosticSeverity.Error).ToList();
        return ([.. reported], errors);
    }


    const string Usings = "using System.Threading; using System.Threading.Tasks; using Shiny.Actors; using System.Text.Json.Serialization;\n";


    [Fact]
    public void A_Token_Does_Not_Tell_Overloads_Apart()
    {
        var (reported, _) = Run(Usings + """
            public interface IA : IActor
            {
                Task Foo(int x);
                Task Foo(int x, CancellationToken ct);
            }
            """);

        var diagnostic = Assert.Single(reported, x => x.Id == "SACT012");
        Assert.Contains("Foo(int)", diagnostic.GetMessage());
        var at = diagnostic.Location.GetLineSpan();
        Assert.Equal(("Source.cs", 4), (at.Path, at.StartLinePosition.Line)); // the second Foo
    }


    [Fact]
    public void Inherited_Methods_With_One_Name_Collide()
    {
        var (reported, _) = Run(Usings + """
            public interface IOne : IActor { Task Foo(); }
            public interface ITwo : IActor { Task Foo(); }
            public interface IBoth : IOne, ITwo { }
            """);

        Assert.Single(reported, x => x.Id == "SACT012" && x.GetMessage().Contains("IBoth"));
    }


    [Fact]
    public void Two_Interfaces_Cannot_Share_A_Wire_Name()
    {
        var (reported, _) = Run(Usings + """
            [ActorName("same")] public interface IOne : IActor { Task Foo(); }
            [ActorName("same")] public interface ITwo : IActor { Task Bar(); }
            """);

        Assert.Single(reported, x => x.Id == "SACT013");
    }


    [Fact]
    public void A_OneWay_Token_Is_Warned_About_But_Still_Compiles()
    {
        var (reported, errors) = Run(Usings + """
            public interface IA : IActor { [OneWay] Task Ping(CancellationToken ct); }
            public class A : Actor, IA { public Task Ping(CancellationToken ct) => Task.CompletedTask; }
            """);

        var warning = Assert.Single(reported, x => x.Id == "SACT014");
        Assert.Equal(DiagnosticSeverity.Warning, warning.Severity);
        Assert.Empty(errors);
    }


    [Fact]
    public void Wire_Types_Without_Json_Metadata_Are_Reported()
    {
        var (reported, _) = Run(Usings + """
            public record Covered(string Name, Nested Inner);
            public record Nested(int Value);
            public record Uncovered(string Name);

            public interface IA : IActor
            {
                Task Covered(Covered c);
                Task<Nested> Reached();
                Task<int> Primitive(string s);
                Task Missing(Uncovered u);
                Task<Uncovered[]> MissingArray();
            }

            [JsonSerializable(typeof(Covered))]
            public partial class Json : JsonSerializerContext;
            """);

        var missing = reported.Where(x => x.Id == "SACT015").Select(x => x.GetMessage()).ToList();
        Assert.Equal(2, missing.Count);
        Assert.Contains(missing, x => x.StartsWith("'Uncovered'"));
        Assert.Contains(missing, x => x.StartsWith("'Uncovered[]'"));
        Assert.All(reported.Where(x => x.Id == "SACT015"), x => Assert.Equal(DiagnosticSeverity.Info, x.Severity));
    }


    [Fact]
    public void Awkward_Names_And_Defaults_Generate_Code_That_Compiles()
    {
        var (reported, errors) = Run(Usings + """
            public enum Mode { A, B }
            public interface IA : IActor
            {
                Task @class(int @event);
                Task<int> Shadow(int __actor, CancellationToken __ct);
                Task<int> Token(CancellationToken? ct);
                Task Tuple((int a, string b) pair, System.Collections.Generic.List<(int x, int y)> list);
            }
            public class A(Mode mode = Mode.B, Mode? maybe = Mode.A, decimal d = 2.5m, float f = float.PositiveInfinity, double n = double.NaN, string s = "x", uint u = 4000000000, short h = -2) : Actor, IA
            {
                public Task @class(int @event) => Task.CompletedTask;
                public Task<int> Shadow(int __actor, CancellationToken __ct) => Task.FromResult(__actor);
                public Task<int> Token(CancellationToken? ct) => Task.FromResult(0);
                public Task Tuple((int a, string b) pair, System.Collections.Generic.List<(int x, int y)> list) => Task.CompletedTask;
            }
            """);

        Assert.DoesNotContain(reported, x => x.Severity == DiagnosticSeverity.Error);
        Assert.Empty(errors);
    }


    [Fact]
    public void Editing_A_File_Without_Moving_Declarations_Keeps_The_Output_Cached()
    {
        const string source = Usings + """
            public interface IA : IActor { Task Foo(int x); Task Foo(int x, CancellationToken ct); }
            """;

        var compilation = Compile(source);
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            [new ActorGenerator().AsSourceGenerator()],
            parseOptions: Parse,
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true)
        );
        driver = driver.RunGenerators(compilation, TestContext.Current.CancellationToken);

        // a new syntax tree with the declaration where it was: diagnostics hold plain locations, so nothing compares unequal
        var edited = compilation.ReplaceSyntaxTree(compilation.SyntaxTrees[0], CSharpSyntaxTree.ParseText(source + "\n// edited\n", Parse, path: "Source.cs", cancellationToken: TestContext.Current.CancellationToken));
        driver = driver.RunGenerators(edited, TestContext.Current.CancellationToken);

        var outputs = driver.GetRunResult().Results[0].TrackedOutputSteps.SelectMany(x => x.Value).SelectMany(x => x.Outputs).ToList();
        Assert.NotEmpty(outputs);
        Assert.All(outputs, x => Assert.Equal(IncrementalStepRunReason.Cached, x.Reason));
    }
}
