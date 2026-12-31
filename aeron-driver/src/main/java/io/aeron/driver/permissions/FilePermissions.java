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

import io.aeron.exceptions.ConfigurationException;
import org.agrona.SystemUtil;

import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.EnumSet;
import java.util.Set;

/**
 * Helper class to validate and translate octal integer based file permissions to {@link PosixFilePermission}.
 */
public final class FilePermissions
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

    /**
     * Read, write, and execute for user, group, and others.
     */
    public static final int ALL_PERMISSIONS =
        S_IRUSR | S_IWUSR | S_IXUSR | S_IRGRP | S_IWGRP | S_IXGRP | S_IROTH | S_IWOTH | S_IXOTH;

    /**
     * Read and write for user, group, and others.
     */
    public static final int ALL_READWRITE = S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH | S_IWOTH;

    /**
     * Validate that a pair of directory and file permissions are sensible for the {@link io.aeron.driver.MediaDriver}.
     * <p>
     * The following is checked:
     * <ul>
     *     <li>filePermissions must be in the range 0 to {@link #ALL_READWRITE}.</li>
     *     <li>directoryPermissions must be in the range 0 to {@link #ALL_PERMISSIONS}.</li>
     *     <li>filePermissions must not be executable.</li>
     *     <li>filePermissions must at least be readable and writeable for user.</li>
     *     <li>directoryPermissions must at least be readable, writeable, and executable for user.</li>
     *     <li>if filePermissions are group or other readable/writeable, directoryPermissions must be
     *     group or other readable/executable, respectively.</li>
     * </ul>
     *
     * @param directoryPermissions permissions used when the media driver creates directories.
     * @param filePermissions      permissions used when the media driver creates files.
     * @throws ConfigurationException if violate any of the above rules.
     */
    public static void validatePermissions(final int directoryPermissions, final int filePermissions)
    {
        if (filePermissions < 0 || filePermissions > ALL_READWRITE)
        {
            final String message = String.format(
                "filePermissions should be between 0 and %o: %o", ALL_READWRITE, filePermissions);
            throw new ConfigurationException(message);
        }

        if (directoryPermissions < 0 || directoryPermissions > ALL_PERMISSIONS)
        {
            final String message = String.format(
                "directoryPermissions should be between 0 and %o: %o", ALL_PERMISSIONS, directoryPermissions);
            throw new ConfigurationException(message);
        }

        if (0 != (filePermissions & (S_IXUSR | S_IXGRP | S_IXOTH)))
        {
            final String message = String.format("filePermissions should not be executable: %o", filePermissions);
            throw new ConfigurationException(message);
        }

        if ((filePermissions & (S_IRUSR | S_IWUSR)) != (S_IRUSR | S_IWUSR))
        {
            final String message = String.format(
                "filePermissions needs to be at least user readable/writeable: %o", filePermissions);
            throw new ConfigurationException(message);
        }

        if ((directoryPermissions & (S_IRUSR | S_IWUSR | S_IXUSR)) != (S_IRUSR | S_IWUSR | S_IXUSR))
        {
            final String message = String.format(
                "directoryPermissions needs to be at least user readable/writeable/executable: %o",
                directoryPermissions);
            throw new ConfigurationException(message);
        }

        if (0 != (filePermissions & (S_IRGRP | S_IWGRP)))
        {
            if ((directoryPermissions & (S_IRGRP | S_IXGRP)) != (S_IRGRP | S_IXGRP))
            {
                final String message = String.format(
                    "directoryPermissions needs to be group readable/executable if filePermissions is group " +
                    "readable/writeable: directory=%o file=%o", directoryPermissions, filePermissions);
                throw new ConfigurationException(message);
            }
        }

        if (0 != (filePermissions & (S_IROTH | S_IWOTH)))
        {
            if ((directoryPermissions & (S_IROTH | S_IXOTH)) != (S_IROTH | S_IXOTH))
            {
                final String message = String.format(
                    "directoryPermissions needs to be other readable/executable if filePermissions is other " +
                    "readable/writeable: directory=%o file=%o", directoryPermissions, filePermissions);
                throw new ConfigurationException(message);
            }
        }
    }

    /**
     * Translate octal integer based file permissions to set of {@link PosixFilePermission}s.
     *
     * @param permissions used by the media driver.
     * @return a set of {@link PosixFilePermission}s.
     */
    public static Set<PosixFilePermission> translateToPermissions(final int permissions)
    {
        final Set<PosixFilePermission> posixFilePermissionsSet = EnumSet.noneOf(PosixFilePermission.class);

        if ((S_IRUSR & permissions) == S_IRUSR)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OWNER_READ);
        }
        if ((S_IWUSR & permissions) == S_IWUSR)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OWNER_WRITE);
        }
        if ((S_IXUSR & permissions) == S_IXUSR)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OWNER_EXECUTE);
        }

        if ((S_IRGRP & permissions) == S_IRGRP)
        {
            posixFilePermissionsSet.add(PosixFilePermission.GROUP_READ);
        }
        if ((S_IWGRP & permissions) == S_IWGRP)
        {
            posixFilePermissionsSet.add(PosixFilePermission.GROUP_WRITE);
        }
        if ((S_IXGRP & permissions) == S_IXGRP)
        {
            posixFilePermissionsSet.add(PosixFilePermission.GROUP_EXECUTE);
        }

        if ((S_IROTH & permissions) == S_IROTH)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OTHERS_READ);
        }
        if ((S_IWOTH & permissions) == S_IWOTH)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OTHERS_WRITE);
        }
        if ((S_IXOTH & permissions) == S_IXOTH)
        {
            posixFilePermissionsSet.add(PosixFilePermission.OTHERS_EXECUTE);
        }

        return posixFilePermissionsSet;
    }

    /**
     * Translate octal integer based file permissions to an array of {@link FileAttribute}s.
     * Only Linux and Mac are currently supported. Windows will return an empty array.
     *
     * @param permissions used by the media driver.
     * @return an array of {@link FileAttribute}s.
     */
    public static FileAttribute<?>[] translateToFileAttributes(final int permissions)
    {
        if (SystemUtil.isLinux() || SystemUtil.isMac())
        {
            final Set<PosixFilePermission> posixFilePermissionsSet = translateToPermissions(permissions);
            return new FileAttribute<?>[] { PosixFilePermissions.asFileAttribute(posixFilePermissionsSet) };
        }

        return new FileAttribute<?>[0];
    }
}
