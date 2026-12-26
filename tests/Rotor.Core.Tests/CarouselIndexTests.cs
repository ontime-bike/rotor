namespace Rotor.Core.Tests;

public class CarouselIndexTests
{
    private static List<string> Drain(CarouselIndex index, long now)
    {
        var result = new List<string>();
        while (index.TryTakeDue(now, out var id))
        {
            result.Add(id);
        }

        return result;
    }

    [Fact]
    public void TakesDueTasksOldestFirstAcrossAndWithinSlots()
    {
        var index = new CarouselIndex(1000);
        index.Add("c", 5_500);
        index.Add("b", 1_900);
        index.Add("a", 1_100);
        index.Add("later", 9_000);
        index.Add("negative", -1);

        Assert.Equal(["negative", "a", "b", "c"], Drain(index, 6_000));
        Assert.Equal(1, index.Count);
        Assert.Equal(9_000, index.NextScheduleAt);
    }

    [Fact]
    public void DoesNotTakeTasksLaterInTheCurrentSlot()
    {
        var index = new CarouselIndex(1000);
        index.Add("early", 1_100);
        index.Add("late", 1_900);

        Assert.Equal(["early"], Drain(index, 1_500));
        Assert.Equal(["late"], Drain(index, 1_900));
    }

    [Fact]
    public void SlotCanBeEmptiedByRemovalAndReused()
    {
        var index = new CarouselIndex(100);
        index.Add("a", 250);
        Assert.True(index.Remove("a", 250));
        Assert.False(index.Remove("a", 250));
        Assert.Null(index.NextScheduleAt);

        index.Add("b", 260);

        Assert.Equal(["b"], Drain(index, 1_000));
        Assert.Null(index.NextScheduleAt);
    }
}
