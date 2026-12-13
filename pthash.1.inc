[NAME]
pthash \- build a minimal perfect hash function

[DESCRIPTION]

.IX Header "DESCRIPTION"
PTHash is a C++ library implementing fast and compact minimal perfect hash functions.
.PP
.IP \[bu] 2
Minimal and Non\-Minimal Perfect Hash Functions
.IP \[bu] 2
Compiled to C++ headers, with order\-preserving lookups and false\-positive detection
.IP \[bu] 2
Space/Time Efficiency: fast lookup within compressed space
.IP \[bu] 2
External\-Memory Scaling
.IP \[bu] 2
Multi\-Threaded Construction
.IP \[bu] 2
Configurable: can offer different trade\-offs (between construction
time, lookup time, and space effectiveness)
.PP
Given a set \fIS\fR of \fIn\fR distinct keys, a function \fIf\fR that bijectively maps the keys of \fIS\fR into the first \fIn\fR natural numbers is called a \fIminimal perfect hash function\fR (MPHF) for \fIS\fR.
Algorithms that find such functions when \fIn\fR is large and retain constant evaluation time are of practical interest.
For instance, search engines and databases typically use minimal perfect hash functions to quickly assign identifiers to static sets of variable\-length keys such as strings.
.SS "Enable Multi\-Threading"
You can always specify to use multiple threads for construction
with \fB\-t\fR. For example, just append \fB\-t 4\fR to any of the build
commands to use 4 parallel threads.
.SS "Building Perfect Hash Functions (not Minimal)"
Just do not specify the \fB\-\-minimal\fR flag.
.SS "Reading Keys from Standard Input"
You can make \fBpthash\fR read the keys from standard input using pipelining
in combination with option \fB\-i \-\fR. This is very useful when building keys from compressed files:
.PP
.Vb
\&    zstdcat foo.txt.zst | pthash \-\-minimal \-l 3.4 \-a 0.94 \-e R\-R \-b skew \-n 1000000 \-q 0 \-m 1 \-i \- \-o foo.mph \-\-external
.Ve
.PP
It is then \fBnot\fR possible to use \fB\-\-check\fR, \fB\-\-ordered\fR, \fB\-\-keys\-index\fR, \fB\-\-keys\fR,
nor to benchmark lookups, as they need to re\-iterate over the keys from the stream.
.SS "Compiling to C++ Headers"
With an output file ending in \fI.hpp\fR, or \fB\-\-compile\fR, the function is compiled to a C++ header,
to include it in a program: no file to load at run\-time, and no data file to install.
The header defines, for \fIuint64_t\fR keys, or \fIstd::string_view\fR keys with \fB\-i\fR:
.IP "\fIuint64_t pthash_unordered_lookup(key)\fR" 4
the position of the key, by the function.
.IP "\fIuint64_t pthash_lookup(key)\fR" 4
the index of the key in the input, an order\-preserving lookup.
With \fB\-\-ordered\fR, or by the header of \fB\-\-keys\-index\fR \fIfile.hpp\fR.
.IP "\fIuint64_t pthash_find(key)\fR" 4
the position of the key, or \fIpthash_not_found\fR for keys not in the set,
i.e. the false\-positives of the function.
By the header of \fB\-\-keys\fR \fIfile.hpp\fR, which may be the output file.
The keys are compressed: 64\-bit keys in the bits of the largest key,
strings concatenated with their offsets as Elias\-Fano sequence.
.PP
Without \fI.hpp\fR the tables of \fB\-\-keys\-index\fR and \fB\-\-keys\fR are binary files.

[EXAMPLES]

.IX Header "EXAMPLES"
.Vb
\&    pthash \-n 10000000 \-l 4.3 \-a 0.99 \-e D\-D \-b skew \-q 3000000 \-s 0 \-p 2000000 \-t 8 \-\-minimal \-\-check
.Ve
.PP
Builds a partitioned MPHF over 10M random 64\-bit keys, with lambda = 4.3, alpha = 0.99,
the encoder D\-D (dictionary\-dictionary) and the skew bucketer, checks it and measures the lookup time.
.PP
.Vb
\&    pthash \-n 39459925 \-i uk\-2005.urls \-l 3.5 \-e R\-int \-b skew \-s 0 \-q 3000000 \-t 8 \-\-dense \-\-minimal \-o urls.mph
.Ve
.PP
Builds a dense partitioned MPHF of the strings of a file, one per line, and serializes it to \fIurls.mph\fR.
.PP
.Vb
\&    pthash \-n 1000 \-i words.txt \-l 5 \-a 0.97 \-e D\-D \-b skew \-q 0 \-\-minimal \-o words.hpp \-\-ordered \-\-keys words.hpp
.Ve
.PP
Compiles a MPHF of the words of a file to the C++ header \fIwords.hpp\fR, with \fIpthash_lookup(word)\fR
returning the line of a word, and \fIpthash_find(word)\fR returning \fIpthash_not_found\fR for other words.

[AUTHOR]

.IP "Giulio Ermanno Pibiri <https://jermp.github.io/>, <giulioermanno.pibiri@unive.it>" 4
.PD 0
.IP "Roberto Trani, <roberto.trani@isti.cnr.it>" 4
.IP "Reini Urban <https://github.com/rurban/>, <reini.urban@gmail.com>" 4
