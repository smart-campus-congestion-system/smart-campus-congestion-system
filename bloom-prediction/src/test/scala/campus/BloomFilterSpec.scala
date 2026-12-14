package campus

import org.scalatest.funsuite.AnyFunSuite

final class BloomFilterSpec extends AnyFunSuite {

  test("Bloom Filter finds inserted values") {
    val filter = new BloomFilter(numBits = 1000, numHashes = 5)

    filter.add("event-1")
    filter.add("event-2")

    assert(filter.mightContain("event-1"))
    assert(filter.mightContain("event-2"))
    assert(filter.itemsCount == 2)
  }

  test("Bloom Filter starts with no inserted value") {
    val filter = new BloomFilter(100)

    assert(!filter.mightContain("event-unknown"))
  }

  test("addIfNew accepts new values and rejects probable duplicates") {
    val filter = new BloomFilter(numBits = 1000, numHashes = 5)

    assert(filter.addIfNew("event-1"))
    assert(!filter.addIfNew("event-1"))
    assert(filter.itemsCount == 1)
  }

  test("factory methods create valid filters") {
    val expected = BloomFilter.forExpected(items = 100, p = 0.01)
    val byBits = BloomFilter.withBitsPerItem(items = 100, bitsPerItem = 10.0)

    assert(expected.numberOfBits > 0)
    assert(expected.numHashes > 0)
    assert(byBits.numberOfBits == 1000)
    assert(byBits.numHashes > 0)
    assert(BloomFilter.theoreticalFppOptimal(10.0) > 0.0)
  }

  test("Exact Set counts duplicated event IDs") {
    val ids = Seq("e1", "e2", "e1", "e3", "e2")

    assert(ExactSetDedup.duplicateCount(ids) == 2)
    assert(ExactSetDedup.uniqueCount(ids) == 3)
  }
}
