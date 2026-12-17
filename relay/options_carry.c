/* options_carry.c (2026-12-16): the price of owning a stock through its options, from an options table on stdin.
   In:  csv lines date,symbol,expiration,strike,call_put,bid,ask  in that order of keys (the table's own order). argv[1] = a file of symbols to keep.
   Out: date,symbol,expiration,forward,spread_of_forwards,median_quote_width,pairs,median_call_plus_put  (one line per expiration)
   A call bought and a put sold at the same strike is a promise to buy the stock at that strike. So strike + call - put is the price the option market
   puts on the stock at expiration. The six strikes where call and put cost about the same are used (the most traded, and the least bent by early
   exercise); the forward is their median. The interest on the small call minus put leg uses 4% a year, which moves the answer by under a basis point. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>
#define M 4096
static char *keep[8192]; static int nk; static int cmp(const void *a, const void *b) { return strcmp(*(char *const *)a, *(char *const *)b); }
static int cd(const void *a, const void *b) { double x = *(const double *)a, y = *(const double *)b; return x < y ? -1 : x > y; }
typedef struct { double k, c, p, w; int f; } S;
static int cs(const void *a, const void *b) { double x = fabs(((const S *)a)->c - ((const S *)a)->p), y = fabs(((const S *)b)->c - ((const S *)b)->p); return x < y ? -1 : x > y; }
static long day(const char *s) { int y = atoi(s), m = atoi(s + 5), d = atoi(s + 8); if (m <= 2) { y--; m += 12; } return 365L * y + y / 4 - y / 100 + y / 400 + (153 * (m - 3) + 2) / 5 + d; }
static S v[M]; static int n; static char key[96], cur[96];
static double med(double *x, int m) { qsort(x, m, 8, cd); return m % 2 ? x[m / 2] : .5 * (x[m / 2 - 1] + x[m / 2]); }
static void flush(void) {
  S g[M]; int m = 0; for (int i = 0; i < n; i++) if (v[i].f == 3) g[m++] = v[i]; n = 0; if (m < 3) return; qsort(g, m, sizeof(S), cs); if (m > 6) m = 6;
  char d[16], e[16], s[32]; if (sscanf(cur, "%15[^,],%31[^,],%15s", d, s, e) != 3) return; double T = (day(e) - day(d)) / 365.; if (T <= 0) return;
  double F[6], W[6], Q[6]; for (int i = 0; i < m; i++) { F[i] = g[i].k + (g[i].c - g[i].p) * exp(.04 * T); W[i] = g[i].w; Q[i] = g[i].c + g[i].p; }
  double f = med(F, m), w = med(W, m), q = med(Q, m); printf("%s,%.4f,%.4f,%.3f,%d,%.4f\n", cur, f, F[m - 1 - (m > 4)] - F[m > 4], w, m, q);
}
int main(int ac, char **av) {
  char b[512]; FILE *f = ac > 1 ? fopen(av[1], "r") : 0; if (f) { while (fgets(b, 64, f) && nk < 8192) { b[strcspn(b, "\r\n")] = 0; if (*b) keep[nk++] = strdup(b); } fclose(f); qsort(keep, nk, sizeof(char *), cmp); }
  long in = 0; while (fgets(b, sizeof b, stdin)) {
    char *q[8]; int k = 0; for (char *p = strtok(b, ",\r\n"); p && k < 8; p = strtok(0, ",\r\n")) { if (*p == '"') { p++; p[strcspn(p, "\"")] = 0; } q[k++] = p; } if (k < 7 || q[0][4] != '-') continue; in++;
    char *sy = q[1]; if (nk && !bsearch(&sy, keep, nk, sizeof(char *), cmp)) continue; q[0][10] = q[2][10] = 0; snprintf(key, sizeof key, "%s,%s,%s", q[0], q[1], q[2]); if (strcmp(key, cur)) { flush(); strcpy(cur, key); }
    double K = atof(q[3]), bd = atof(q[5]), as = atof(q[6]); if (!(bd > 0 && as >= bd)) continue; int call = q[4][0] == 'C' || q[4][0] == 'c', i = n - 1; while (i >= 0 && v[i].k != K) i--; if (i < 0) { if (n >= M) continue; i = n++; memset(&v[i], 0, sizeof(S)); v[i].k = K; }
    if (call) v[i].c = .5 * (bd + as), v[i].f |= 1; else v[i].p = .5 * (bd + as), v[i].f |= 2; v[i].w += as - bd;
  }
  flush(); fprintf(stderr, "options_carry: %ld quotes read\n", in); return 0;
}
