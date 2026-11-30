namespace Shiny.Actors.Remoting;


/// <summary>What a remote caller wants to do with a stream - for the authorize callbacks of every transport.</summary>
public enum ActorStreamAccess
{
    Publish,
    Subscribe
}
