package com.hippo.ehviewer.jni

import java.nio.ByteBuffer

external fun releaseByteBuffer(buffer: ByteBuffer)
external fun openArchive(fd: Int, size: Long, sortEntries: Boolean): Int
external fun extractToByteBuffer(index: Int): ByteBuffer?
external fun extractToFd(index: Int, fd: Int): Boolean
external fun getExtension(index: Int): String
external fun needPassword(): Boolean
external fun providePassword(str: String): Boolean
external fun closeArchive()
external fun archiveFdBatch(fdBatch: IntArray, names: Array<String>, arcFd: Int, size: Int)
/** New task only: returns a native writer handle, or zero if the ZIP fd cannot be opened. */
external fun newZipWriter(arcFd: Int): Long
external fun writeZipEntry(writer: Long, sourceFd: Int, entryName: String, expectedSize: Long, expectedSha1: String): Boolean
/** Finalizes the ZIP; releases the handle even on failure. Returns true only after checked close completes. */
external fun finishZipWriter(writer: Long): Boolean
/** Abort an uncommitted staging session: never finalizes its ZIP central directory. Always releases the handle and its buffer. */
external fun abortZipWriter(writer: Long)
