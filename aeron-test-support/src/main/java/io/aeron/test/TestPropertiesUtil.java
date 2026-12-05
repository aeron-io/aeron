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

package io.aeron.test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.function.Function;

/**
 * Utility operations for handling system properties.
 */
public final class TestPropertiesUtil
{
    private TestPropertiesUtil()
    {
    }

    /**
     * Placeholder for a null value.
     */
    public static final String NULL_SENTINEL = "@null";

    /**
     * Back up the system properties in the supplied newProperties and immediately override
     * the currently loaded ones.
     *
     * @param backup        to store the backed up properties to.
     * @param newProperties to define which properties to back up and override.
     * @return the backup properties for a fluent API.
     */
    public static Properties backupAndOverrideSystemProperties(final Properties backup, final Properties newProperties)
    {
        final Properties result = backupSystemProperties(backup, newProperties);
        System.getProperties().putAll(newProperties);
        return result;
    }

    /**
     * Back up the system properties in the supplied newProperties and immediately override
     * the currently loaded ones.
     *
     * @param backup        to store the backed up properties to.
     * @param properties    a list of key/value pairs to be set as system properties. This should be an even number
     *                      of entries in the array.
     * @return the backup properties for a fluent API.
     */
    public static Properties backupAndSetSystemProperties(final Properties backup, final String... properties)
    {
        if (0 != properties.length % 2)
        {
            throw new IllegalArgumentException(
                "properties should be an even number of values of the form 'key, value, key, value...'");
        }

        final Properties newProperties = new Properties();
        for (int i = 0; i < properties.length; i += 2)
        {
            newProperties.setProperty(properties[i], properties[i + 1]);
        }

        return backupAndOverrideSystemProperties(backup, newProperties);
    }

    /**
     * Back up the system properties specified in the supplied newProperties collection to the backup properties
     * collection. Will track <code>null</code> values with the {@link #NULL_SENTINEL}.
     *
     * @param backup        To store the backed up properties to.
     * @param newProperties To define which properties to back up.
     * @return              the backup properties for a fluent API.
     */
    public static Properties backupSystemProperties(final Properties backup, final Properties newProperties)
    {
        for (final String key : newProperties.stringPropertyNames())
        {
            final String value = System.getProperty(key);
            if (!backup.containsKey(key))
            {
                if (null == value)
                {
                    backup.setProperty(key, NULL_SENTINEL);
                }
                else
                {
                    backup.setProperty(key, System.getProperty(key));
                }
            }
        }

        return backup;
    }

    /**
     * Restore the supplied properties back to the system properties.  Will track <code>null</code> values with the
     * {@link #NULL_SENTINEL}.
     *
     * @param backup to restore to system properties.
     */
    public static void restoreSystemProperties(final Properties backup)
    {
        for (final String key : backup.stringPropertyNames())
        {
            final String value = backup.getProperty(key);
            if (NULL_SENTINEL.equals(value))
            {
                System.clearProperty(key);
            }
            else
            {
                System.setProperty(key, value);
            }
        }
    }

    /**
     * Assert that contexts created from a {@link Properties} instance take none of their configuration from the system
     * properties. Every configuration property which the given classes declare as a public {@code *_PROP_NAME}
     * constant is set in the system properties to a value which would change a context that read it, first a number
     * and then {@code "true"}. Each context created from empty properties must then be the same, field by field, as one
     * created before the system properties were set.
     *
     * @param configurationClasses which declare the configuration properties as public {@code *_PROP_NAME} constants.
     * @param contextFactories     which create a context from the supplied properties, e.g. {@code Context::new}.
     */
    @SafeVarargs
    public static void assertConfigurationNotReadFromSystemProperties(
        final List<Class<?>> configurationClasses, final Function<Properties, ?>... contextFactories)
    {
        for (final Function<Properties, ?> contextFactory : contextFactories)
        {
            final Object expected = contextFactory.apply(new Properties());
            for (final String systemValue : List.of("1234567", "true"))
            {
                final Properties backup = new Properties();
                backupAndOverrideSystemProperties(
                    backup, everyConfigurationProperty(configurationClasses, systemValue));
                try
                {
                    assertSameConfiguration(expected, contextFactory.apply(new Properties()), systemValue);
                }
                finally
                {
                    restoreSystemProperties(backup);
                }
            }
        }
    }

    private static Properties everyConfigurationProperty(
        final List<Class<?>> configurationClasses, final String value)
    {
        final Properties properties = new Properties();
        for (final Class<?> configurationClass : configurationClasses)
        {
            for (final Field field : configurationClass.getFields())
            {
                if (Modifier.isStatic(field.getModifiers()) &&
                    String.class == field.getType() &&
                    field.getName().endsWith("_PROP_NAME"))
                {
                    properties.setProperty((String)fieldValue(field, null), value);
                }
            }
        }

        return properties;
    }

    private static void assertSameConfiguration(final Object expected, final Object actual, final String systemValue)
    {
        for (Class<?> type = expected.getClass(); Object.class != type; type = type.getSuperclass())
        {
            for (final Field field : type.getDeclaredFields())
            {
                final Class<?> fieldType = field.getType();
                if (!Modifier.isStatic(field.getModifiers()) &&
                    (fieldType.isPrimitive() || fieldType.isEnum() || fieldType == String.class ||
                    Number.class.isAssignableFrom(fieldType) || fieldType == Boolean.class ||
                    fieldType == byte[].class))
                {
                    field.setAccessible(true);
                    final Object expectedValue = fieldValue(field, expected);
                    final Object actualValue = fieldValue(field, actual);
                    final boolean equal = expectedValue instanceof byte[] ?
                        Arrays.equals((byte[])expectedValue, (byte[])actualValue) :
                        Objects.equals(expectedValue, actualValue);
                    if (!equal)
                    {
                        throw new AssertionError(
                            type.getName() + "." + field.getName() + " read the system properties set to " +
                            systemValue + ": expected=" + expectedValue + " actual=" + actualValue);
                    }
                }
            }
        }
    }

    private static Object fieldValue(final Field field, final Object target)
    {
        try
        {
            return field.get(target);
        }
        catch (final IllegalAccessException ex)
        {
            throw new IllegalStateException(ex);
        }
    }
}
