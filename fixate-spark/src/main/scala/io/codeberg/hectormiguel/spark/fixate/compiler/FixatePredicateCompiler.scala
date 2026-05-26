package io.codeberg.hectormiguel.spark.fixate.compiler

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.connector.expressions.Expression
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.types.StructType

/**
 * Compiles V2 `Predicate` trees (Proposal 00) into the native engine's filter program: a flat
 * array of leaf comparisons (`PushedFilter`, marshalled to FilterDefinition[]) plus an optional
 * boolean node tree (`CompiledNode`, marshalled to FilterNode[]) composing them with AND/OR/NOT.
 *
 * This is what lets the V2 surface push `(a < 5 OR b > 10) AND c IS NOT NULL` in one native pass
 * — the legacy V1 list API could only AND a flat list. Leaf compilation (and all its guardrails)
 * is delegated to `FixateFilterCompiler.compilePredicateLeaf`.
 *
 * Each top-level predicate is all-or-nothing: if any part of it fails to compile, the whole
 * predicate is returned as residual for Spark to evaluate post-scan (generalizing the FIX-002
 * contract). When every pushed predicate is a pure conjunction of leaves (no OR/NOT anywhere),
 * the node array is left empty and the engine ANDs the leaves directly (flat-AND parity).
 */
object FixatePredicateCompiler {

  // FilterNodeKind codes, matching the Odin FilterNodeKind enum / Layouts.FilterNodeLayout.
  final val KIND_LEAF: Byte = 0
  final val KIND_AND: Byte = 1
  final val KIND_OR: Byte = 2
  final val KIND_NOT: Byte = 3

  /** One marshalled predicate-tree node. For Leaf, childA indexes leaves[]; for And/Or,
   *  childA/childB index nodes[]; for Not, childA is the only child node. */
  final case class CompiledNode(kind: Byte, childA: Int, childB: Int)

  /** The compiled native filter program: leaf comparisons + the (possibly empty) node tree. */
  final case class PredicateProgram(leaves: Array[PushedFilter], nodes: Array[CompiledNode]) {
    def isEmpty: Boolean = leaves.isEmpty
  }

  object PredicateProgram {
    val empty: PredicateProgram = PredicateProgram(Array.empty, Array.empty)
  }

  /** Result of pushing a predicate array: the pushed subset (for plan display), the residual
   *  Spark must still evaluate, and the compiled program. */
  final case class CompileResult(
      pushed: Array[Predicate],
      residual: Array[Predicate],
      program: PredicateProgram
  )

  // Intermediate boolean tree built per top-level predicate before materialization.
  private sealed trait Node
  private final case class LeafN(pf: PushedFilter) extends Node
  private final case class AndN(l: Node, r: Node) extends Node
  private final case class OrN(l: Node, r: Node) extends Node
  private final case class NotN(c: Node) extends Node

  /**
   * Compiles the predicate array against the schema. `positions` is the shared column
   * (offset,length) map (FixateFilterCompiler.fieldPositions) so leaves resolve their raw-record
   * window identically to the V1 path.
   */
  def compile(
      predicates: Array[Predicate],
      schema: StructType,
      positions: Map[String, (Int, Int)]
  ): CompileResult = {
    if (predicates == null || predicates.isEmpty) {
      return CompileResult(Array.empty, Array.empty, PredicateProgram.empty)
    }
    val pushed = ArrayBuffer[Predicate]()
    val residual = ArrayBuffer[Predicate]()
    val roots = ArrayBuffer[Node]() // accepted top-level predicate roots (AND-combined overall)

    for (p <- predicates) {
      build(p, schema, positions) match {
        case Some(node) => pushed += p; roots += node
        case None        => residual += p
      }
    }

    if (roots.isEmpty) {
      return CompileResult(pushed.toArray, residual.toArray, PredicateProgram.empty)
    }
    // Overall predicate = AND of every accepted top-level predicate.
    val root = roots.reduceLeft[Node](AndN)

    val program =
      if (!hasDisjunction(root)) {
        // Pure conjunction of leaves → no node tree needed; engine ANDs the leaves.
        PredicateProgram(collectLeaves(root, ArrayBuffer[PushedFilter]()).toArray, Array.empty)
      } else {
        // OR/NOT present → materialize the full node tree (root last).
        val leaves = ArrayBuffer[PushedFilter]()
        val nodes = ArrayBuffer[CompiledNode]()
        materialize(root, leaves, nodes)
        PredicateProgram(leaves.toArray, nodes.toArray)
      }
    CompileResult(pushed.toArray, residual.toArray, program)
  }

  /** Recursively compiles a predicate into the intermediate tree (all-or-nothing). */
  private def build(p: Predicate, schema: StructType, positions: Map[String, (Int, Int)]): Option[Node] = {
    p.name() match {
      case "AND" if p.children().length == 2 =>
        for {
          l <- asPredicate(p.children()(0)).flatMap(build(_, schema, positions))
          r <- asPredicate(p.children()(1)).flatMap(build(_, schema, positions))
        } yield AndN(l, r)
      case "OR" if p.children().length == 2 =>
        for {
          l <- asPredicate(p.children()(0)).flatMap(build(_, schema, positions))
          r <- asPredicate(p.children()(1)).flatMap(build(_, schema, positions))
        } yield OrN(l, r)
      case "NOT" if p.children().length == 1 =>
        asPredicate(p.children()(0)).flatMap(build(_, schema, positions)).map(NotN)
      case _ =>
        FixateFilterCompiler.compilePredicateLeaf(p, schema, positions).map(LeafN)
    }
  }

  private def asPredicate(e: Expression): Option[Predicate] = e match {
    case p: Predicate => Some(p)
    case _            => None
  }

  private def hasDisjunction(n: Node): Boolean = n match {
    case _: OrN | _: NotN => true
    case AndN(l, r)       => hasDisjunction(l) || hasDisjunction(r)
    case _: LeafN         => false
    case _                => true // unknown → be safe, materialize
  }

  /** Flattens a pure-conjunction tree to its leaves in order. */
  private def collectLeaves(n: Node, out: ArrayBuffer[PushedFilter]): ArrayBuffer[PushedFilter] = {
    n match {
      case LeafN(pf)  => out += pf
      case AndN(l, r) => collectLeaves(l, out); collectLeaves(r, out)
      case _          => // unreachable for a disjunction-free tree
    }
    out
  }

  /** Post-order materialization: appends children before parents so the ROOT is the last node.
   *  Returns the index (into `nodes`) of the node for `n`. */
  private def materialize(n: Node, leaves: ArrayBuffer[PushedFilter], nodes: ArrayBuffer[CompiledNode]): Int = n match {
    case LeafN(pf) =>
      val leafIdx = leaves.length; leaves += pf
      nodes += CompiledNode(KIND_LEAF, leafIdx, 0); nodes.length - 1
    case NotN(c) =>
      val ci = materialize(c, leaves, nodes)
      nodes += CompiledNode(KIND_NOT, ci, 0); nodes.length - 1
    case AndN(l, r) =>
      val li = materialize(l, leaves, nodes); val ri = materialize(r, leaves, nodes)
      nodes += CompiledNode(KIND_AND, li, ri); nodes.length - 1
    case OrN(l, r) =>
      val li = materialize(l, leaves, nodes); val ri = materialize(r, leaves, nodes)
      nodes += CompiledNode(KIND_OR, li, ri); nodes.length - 1
  }
}
