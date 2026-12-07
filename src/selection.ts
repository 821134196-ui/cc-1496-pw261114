// Selection primitives. A selection is a set of row positions within a
// *domain* (the number of rows it was built over). Two representations:
//   - bitmap: one bit per row, best when few rows match (keeps memory low, O(1) test)
//   - dense:  sorted list of positions, best when many rows match (contiguous scan)
// A selection is only meaningful for the domain that produced it. Reusing a
// parent selection on a split child is invalid; split.ts remaps into
// child-local coordinates.

import type { SerializedSelection } from './types.ts';

export interface DenseSelection {
  readonly kind: 'dense';
  readonly domain: number;
  readonly indices: Int32Array;
}

export class BitmapSelection {
  readonly kind = 'bitmap' as const;
  readonly domain: number;
  readonly words: Uint32Array;

  constructor(domain: number) {
    if (domain < 0) throw new Error('domain must be >= 0');
    this.domain = domain;
    this.words = new Uint32Array((domain + 31) >>> 5);
  }

  set(i: number): void {
    if (i < 0 || i >= this.domain) throw new RangeError(`bit ${i} outside domain ${this.domain}`);
    this.words[i >>> 5] |= 1 << (i & 31);
  }

  get(i: number): boolean {
    return ((this.words[i >>> 5] >>> (i & 31)) & 1) === 1;
  }

  setAll(): void {
    this.words.fill(0xffffffff);
    this.clearTail();
  }

  maskTail(): void {
    this.clearTail();
  }

  private clearTail(): void {
    const rem = this.domain & 31;
    if (rem !== 0 && this.words.length > 0) {
      this.words[this.words.length - 1] &= (1 << rem) - 1;
    }
  }

  count(): number {
    let n = 0;
    for (const w of this.words) n += popcount32(w);
    return n;
  }

  and(other: BitmapSelection): BitmapSelection {
    if (this.domain !== other.domain) throw new Error(`domain mismatch ${this.domain} vs ${other.domain}`);
    const out = new BitmapSelection(this.domain);
    for (let w = 0; w < this.words.length; w++) out.words[w] = this.words[w] & other.words[w];
    return out;
  }

  toDense(): DenseSelection {
    const out = new Int32Array(this.count());
    let k = 0;
    for (let w = 0; w < this.words.length; w++) {
      let bits = this.words[w];
      while (bits !== 0) {
        const lsb = bits & -bits;
        const bit = 31 - Math.clz32(lsb);
        out[k++] = (w << 5) + bit;
        bits ^= lsb;
      }
    }
    return { kind: 'dense', domain: this.domain, indices: out };
  }

  *iterate(): IterableIterator<number> {
    for (let i = 0; i < this.domain; i++) if (this.get(i)) yield i;
  }
}

export type Selection = BitmapSelection | DenseSelection;

export const popcount32 = (v: number): number => {
  v = v - ((v >>> 1) & 0x55555555);
  v = (v & 0x33333333) + ((v >>> 2) & 0x33333333);
  return (((v + (v >>> 4)) & 0x0f0f0f0f) * 0x01010101) >>> 24;
};

export function selectedCount(sel: Selection): number {
  return sel.kind === 'bitmap' ? sel.count() : sel.indices.length;
}

export function toBitmap(sel: Selection): BitmapSelection {
  if (sel.kind === 'bitmap') return sel;
  const bm = new BitmapSelection(sel.domain);
  for (let k = 0; k < sel.indices.length; k++) bm.set(sel.indices[k]);
  return bm;
}

export function toDense(sel: Selection): DenseSelection {
  return sel.kind === 'dense' ? sel : sel.toDense();
}

export function* iterate(sel: Selection): IterableIterator<number> {
  if (sel.kind === 'dense') {
    for (let k = 0; k < sel.indices.length; k++) yield sel.indices[k];
  } else {
    yield* sel.iterate();
  }
}

// Dense promotion policy. A dense list costs 4 bytes per hit and turns every
// later read into a pointer-free sequential scan; a bitmap costs 1 bit per row
// regardless of hits but pays a branch per candidate. We compact when the hit
// rate is high enough that dense reads are cheap and worth the allocation.
export const DENSE_PROMOTE_DENSITY = 0.5;

export function density(sel: Selection): number {
  if (sel.domain === 0) return 0;
  return selectedCount(sel) / sel.domain;
}

export function normalizeSelection(sel: Selection): Selection {
  if (sel.kind === 'dense') return sel;
  return density(sel) >= DENSE_PROMOTE_DENSITY ? sel.toDense() : sel;
}

export function assertSelectionWithin(sel: Selection, domain: number): void {
  if (sel.domain !== domain) throw new Error(`selection domain ${sel.domain} != domain ${domain}`);
  if (sel.kind === 'dense') {
    let prev = -1;
    for (let k = 0; k < sel.indices.length; k++) {
      const i = sel.indices[k];
      if (i <= prev || i >= domain) throw new Error(`dense selection out of order/range at ${k}: ${i}`);
      prev = i;
    }
  }
}

export function serializeSelection(sel: Selection): SerializedSelection {
  if (sel.kind === 'dense') return { kind: 'dense', domain: sel.domain, indices: sel.indices.slice() };
  return { kind: 'bitmap', domain: sel.domain, words: sel.words.slice() };
}

export function deserializeSelection(s: SerializedSelection): Selection {
  if (s.kind === 'dense') return { kind: 'dense', domain: s.domain, indices: s.indices };
  const bm = new BitmapSelection(s.domain);
  bm.words.set(s.words);
  return bm;
}
