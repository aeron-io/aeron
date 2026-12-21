/*
 * Copyright 2014-2026 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aeron.driver.permissions;

import org.agrona.SystemUtil;

import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.EnumSet;
import java.util.Set;

public class FilePermissions
{
    private static final int S_IRUSR = 0400;
    private static final int S_IWUSR = 0200;
    private static final int S_IXUSR = 0100;
    private static final int S_IRGRP = (0400 >> 3);
    private static final int S_IWGRP = (0200 >> 3);
    private static final int S_IXGRP = (0100 >> 3);
    private static final int S_IROTH = ((0400 >> 3) >> 3);
    private static final int S_IWOTH = ((0200 >> 3) >> 3);
    private static final int S_IXOTH = ((0100 >> 3) >> 3);

    public static final int ALL_PERMISSIONS =
        S_IRUSR | S_IWUSR | S_IXUSR | S_IRGRP | S_IWGRP | S_IXGRP | S_IROTH | S_IWOTH |  S_IXOTH;
    public static final int ALL_READWRITE = S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH | S_IWOTH;

    public static void validatePermissionModes(final int directoryPermissionMode, final int filePermissionMode)
    {
        if (filePermissionMode < 0 || filePermissionMode > ALL_READWRITE)
        {
            final String message = String.format(
                "filePermissionMode should be between 0 and %o: %o", ALL_READWRITE, filePermissionMode);
            throw new IllegalArgumentException(message);
        }

        if (directoryPermissionMode < 0 || directoryPermissionMode > ALL_PERMISSIONS)
        {
            final String message = String.format(
                "directoryPermissionMode should be between 0 and %o: %o", ALL_PERMISSIONS, directoryPermissionMode);
            throw new IllegalArgumentException(message);
        }

        if (0 != (filePermissionMode & (S_IXUSR | S_IXGRP | S_IXOTH)))
        {
            final String message = String.format("filePermissionMode should not be executable: %o", filePermissionMode);
            throw new IllegalArgumentException(message);
        }

        if ((filePermissionMode & (S_IRUSR | S_IWUSR)) != (S_IRUSR | S_IWUSR))
        {
            final String message = String.format(
                "filePermissionMode needs to be at least user readable/writeable: %o", filePermissionMode);
            throw new IllegalArgumentException(message);
        }

        if ((directoryPermissionMode & (S_IRUSR | S_IWUSR | S_IXUSR)) != (S_IRUSR | S_IWUSR | S_IXUSR))
        {
            final String message = String.format(
                "directoryPermissionMode needs to be at least user readable/writeable/executable: %o",
                directoryPermissionMode);
            throw new IllegalArgumentException(message);
        }

        if ((filePermissionMode & S_IRGRP) == S_IRGRP)
        {
            if ((directoryPermissionMode & S_IXGRP) != S_IXGRP)
            {
                final String message = String.format(
                    "directoryPermissionMode needs to be group executable if filePermissionMode is group readable: " +
                    "directory=%o file=%o", directoryPermissionMode, filePermissionMode);
                throw new IllegalArgumentException(message);
            }
        }

        if ((filePermissionMode & S_IWGRP) == S_IWGRP)
        {
            if ((directoryPermissionMode & (S_IWGRP | S_IXGRP)) != (S_IWGRP | S_IXGRP))
            {
                final String message = String.format(
                    "directoryPermissionMode needs to be group writeable/executable if filePermissionMode is group " +
                    "writeable: directory=%o file=%o", directoryPermissionMode, filePermissionMode);
                throw new IllegalArgumentException(message);
            }
        }

        if ((filePermissionMode & S_IROTH) == S_IROTH)
        {
            if ((directoryPermissionMode & S_IXOTH) != S_IXOTH)
            {
                final String message = String.format(
                    "directoryPermissionMode needs to be other executable if filePermissionMode is other readable: " +
                    "directory=%o file=%o", directoryPermissionMode, filePermissionMode);
                throw new IllegalArgumentException(message);
            }
        }

        if ((filePermissionMode & S_IWOTH) == S_IWOTH)
        {
            if ((directoryPermissionMode & (S_IWOTH | S_IXOTH)) != (S_IWOTH | S_IXOTH))
            {
                final String message = String.format(
                    "directoryPermissionMode needs to be other writeable/executable if filePermissionMode is other " +
                    "writeable: directory=%o file=%o", directoryPermissionMode, filePermissionMode);
                throw new IllegalArgumentException(message);
            }
        }
    }

    public static Set<PosixFilePermission> translateToPermissions(final int permissionMode)
    {
        final Set<PosixFilePermission> posixFilePermissionsSet = EnumSet.noneOf(PosixFilePermission.class);

        if ((S_IRUSR & permissionMode) == S_IRUSR)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OWNER_READ);
        }
        if ((S_IWUSR & permissionMode) == S_IWUSR)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OWNER_WRITE);
        }
        if ((S_IXUSR & permissionMode) == S_IXUSR)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OWNER_EXECUTE);
        }

        if ((S_IRGRP & permissionMode) == S_IRGRP)
        {
            posixFilePermissionsSet.add(PosixFilePermission.GROUP_READ);
        }
        if ((S_IWGRP & permissionMode) == S_IWGRP)
        {
            posixFilePermissionsSet.add(PosixFilePermission.GROUP_WRITE);
        }
        if ((S_IXGRP & permissionMode) == S_IXGRP)
        {
            posixFilePermissionsSet.add(PosixFilePermission.GROUP_EXECUTE);
        }

        if ((S_IROTH & permissionMode) == S_IROTH)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OTHERS_READ);
        }
        if ((S_IWOTH & permissionMode) == S_IWOTH)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OTHERS_WRITE);
        }
        if ((S_IXOTH & permissionMode) == S_IXOTH)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OTHERS_EXECUTE);
        }

        return posixFilePermissionsSet;
    }

    public static FileAttribute<?>[] translate(final int permissionMode)
    {
        if (SystemUtil.isLinux() || SystemUtil.isMac())
        {
            final Set<PosixFilePermission> posixFilePermissionsSet = translateToPermissions(permissionMode);
            return new FileAttribute<?>[] { PosixFilePermissions.asFileAttribute(posixFilePermissionsSet) };
        }

        return new FileAttribute<?>[0];
    }
}
