package campus
import java.util.BitSet
import scala.util.hashing.MurmurHash3

/**
** n = number of bits, m = number of items, k = number of hash functions
 */
final class BloomFilter(val numBits: Int, val numHashes: Int) extends Serializable {

  require(numBits > 0, "numBits must be positive")
  require(numHashes > 0, "numHashes must be positive")

  def this(expectedItems: Int) =
    this(
      BloomFilter.optimalNumBits(math.max(expectedItems, 1), 0.01),
      BloomFilter.optimalNumHashes(
        BloomFilter.optimalNumBits(math.max(expectedItems, 1), 0.01),
        math.max(expectedItems, 1)
      )
    )

  private val bits = new BitSet(numBits)
  private var itemsAdded = 0L

  private def index(item: String, seed: Int): Int =
    Math.floorMod(MurmurHash3.stringHash(item, seed), numBits)

  def add(item: String): Unit = {
    for (seed <- 0 until numHashes) {
      bits.set(index(item, seed))
    }
    itemsAdded += 1
  }

  // false = definitely not in the set, true = probably in the set
  def mightContain(item: String): Boolean = {
    for (seed <- 0 until numHashes) {
      if (!bits.get(index(item, seed))) return false
    }
    true
  }

  def addIfNew(item: String): Boolean = {
    if (mightContain(item)) {
      false
    } else {
      add(item)
      true
    }
  }

  def bitsSet: Int = bits.cardinality()

  def setBitCount: Int = bitsSet

  def numberOfBits: Int = numBits

  def itemsCount: Long = itemsAdded

  def sizeInBytes: Long = (numBits.toLong + 7) / 8

  def currentFpp: Double = math.pow(bitsSet.toDouble / numBits, numHashes)

  def estimatedFalsePositiveRate(items: Long): Double = {
    require(items >= 0, "items must not be negative")
    BloomFilter.theoreticalFpp(numBits, items, numHashes)
  }

  override def toString: String =
    s"BloomFilter(n=$numBits, k=$numHashes, items=$itemsAdded, bitsSet=$bitsSet)"
}

object BloomFilter {

  private val Ln2 = math.log(2)

  def optimalNumBits(items: Long, p: Double): Int =
    math.ceil(-items * math.log(p) / (Ln2 * Ln2)).toInt

  def optimalNumHashes(numBits: Long, items: Long): Int = {
    require(numBits > 0, "numBits must be positive")
    require(items > 0, "items must be positive")
    math.max(1, math.round(Ln2 * numBits / items).toInt)
  }

  def forExpected(items: Int, p: Double): BloomFilter = {
    require(items > 0, "items must be positive")
    require(p > 0.0 && p < 1.0, "p must be between 0 and 1")
    val n = optimalNumBits(items, p)
    new BloomFilter(n, optimalNumHashes(n, items))
  }

  def withBitsPerItem(items: Int, bitsPerItem: Double): BloomFilter = {
    require(items > 0, "items must be positive")
    require(bitsPerItem > 0, "bitsPerItem must be positive")
    val n = math.ceil(items * bitsPerItem).toInt
    new BloomFilter(n, optimalNumHashes(n, items))
  }

  def theoreticalFppOptimal(bitsPerItem: Double): Double =
    math.pow(0.6185, bitsPerItem)

  def theoreticalFpp(numBits: Long, items: Long, numHashes: Int): Double = {
    require(numBits > 0, "numBits must be positive")
    require(items >= 0, "items must not be negative")
    require(numHashes > 0, "numHashes must be positive")
    math.pow(1.0 - math.exp(-numHashes.toDouble * items / numBits), numHashes)
  }
}
